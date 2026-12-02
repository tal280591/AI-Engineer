import { BadRequestException, Injectable } from '@nestjs/common';
import { InjectQueue } from '@nestjs/bullmq';
import { Queue } from 'bullmq';
import { InjectRepository } from '@nestjs/typeorm';
import { Repository } from 'typeorm';
import { randomUUID } from 'crypto';

import { Chunk } from '../chunks/entities/chunk.entity';
import { Job } from './entities/job.entity';
import { Idempotency } from './entities/idempotency.entity';
import { OutboxService } from '../outbox/outbox.service';
import { OutboxEventType } from '../outbox/outbox.types';
import { PlannerService } from '../workflows/planner.service';

const DEFAULT_CHUNK_MAX_ATTEMPTS = 3;
const CHUNK_QUEUE_JOB_NAME = 'analyze-chunk';

interface CreatedChunkJob {
  chunkId: string;
  jobId: string;
  maxAttempts: number;
}

interface CreateJobTransactionResult {
  jobId: string;
  reused: boolean;
  chunksToEnqueue: CreatedChunkJob[];
}

@Injectable()
export class JobsService {
  constructor(
    @InjectQueue('analysis') private queue: Queue,
    @InjectRepository(Job) private jobRepo: Repository<Job>,
    private readonly plannerService: PlannerService,
    private readonly outboxService: OutboxService,
  ) {}

  /**
   * Creates a new analysis job exactly once for an idempotency key.
   *
   * Phase 2 mapping:
   * - Workflow: starts the document analysis pipeline by creating a job and chunks.
   * - Tools: enqueues one BullMQ job per chunk after the DB transaction commits.
   * - Memory: stores the idempotency claim before creating the job.
   * - Guardrails: prevents duplicate POST /jobs requests from creating duplicate jobs
   *   and uses stable BullMQ chunk job IDs to avoid duplicate chunk queue items.
   */
  async createJob(
    text: string,
    headers: { idempotencyKey?: string },
  ): Promise<{ jobId: string; reused: boolean }> {
    this.validateCreateJobInput(text);
    const key = headers.idempotencyKey?.trim();
    if (!key) {
      throw new BadRequestException('Idempotency-Key header is required');
    }
    const result = await this.jobRepo.manager.transaction(
      async (manager): Promise<CreateJobTransactionResult> => {
        // 0) Fast path (nice-to-have)
        const existing = await manager.findOne(Idempotency, {
          where: { key },
        });
        if (existing) {
          return {
            jobId: existing.resourceId,
            reused: true,
            chunksToEnqueue: [],
          };
        }

        // 1) CLAIM the key first (race-safe, no error-code checking)
        const jobId = randomUUID();

        const insertRes = await manager
          .createQueryBuilder()
          .insert()
          .into(Idempotency)
          .values({ key, resourceId: jobId, resourceType: 'job' })
          .orIgnore()
          .execute();

        // If ignored, someone else already claimed it -> return existing jobId
        const inserted = (insertRes.identifiers?.length ?? 0) > 0;

        if (!inserted) {
          const again = await manager.findOne(Idempotency, { where: { key } });
          if (again) {
            return {
              jobId: again.resourceId,
              reused: true,
              chunksToEnqueue: [],
            };
          }

          // extremely rare edge: if DB behaved unexpectedly
          throw new Error('IdempotencyKey claim failed unexpectedly');
        }

        // 2) Create job using the pre-generated jobId
        const job = manager.create(Job, { id: jobId, status: 'pending' });
        await manager.save(job);

        //create plan per workflow type
        await this.plannerService.createPlan('DOCUMENT_ANALYSIS', job, manager);
        await this.plannerService.markStepDone(
          jobId,
          'VALIDATE_INPUT',
          manager,
          { textLength: text.length },
        );

        // 3) Create chunks
        const chunks = this.chunkText(text, 1500);
        await this.plannerService.markStepRunning(
          jobId,
          'PREPARE_UNITS',
          manager,
          { chunkSize: 100, textLength: text.length },
        );

        const chunksToEnqueue: CreatedChunkJob[] = [];
        for (let i = 0; i < chunks.length; i++) {
          const chunk = manager.create(Chunk, {
            job,
            index: i,
            content: chunks[i],
            status: 'pending',
            maxAttempts: DEFAULT_CHUNK_MAX_ATTEMPTS,
          });
          const savedChunk = await manager.save(chunk);
          chunksToEnqueue.push({
            chunkId: savedChunk.id,
            jobId,
            maxAttempts: savedChunk.maxAttempts,
          });
        }

        job.totalChunks = chunks.length;
        await manager.save(job);
        await this.plannerService.markStepDone(
          jobId,
          'PREPARE_UNITS',
          manager,
          { totalChunks: chunks.length },
        );

        // Persist publication intent atomically with the new job and chunks.
        await this.outboxService.createEvent(manager, {
          eventType: OutboxEventType.DISPATCH_CHUNKS,
          payload: { jobId },
        });

        return { jobId, reused: false, chunksToEnqueue };
      },
    );

    // 4) Temporary direct publication until the Outbox dispatcher takes over.
    if (!result.reused) {
      await this.enqueueChunkJobs(result.chunksToEnqueue);
    }

    return { jobId: result.jobId, reused: result.reused };
  }

  async getJob(id: string) {
    return this.jobRepo.findOne({
      where: { id },
      relations: ['chunks', 'executionPlan', 'executionPlan.steps'],
    });
  }

  private async enqueueChunkJobs(chunks: CreatedChunkJob[]): Promise<void> {
    if (chunks.length === 0) return;

    await this.queue.addBulk(
      chunks.map((chunk) => ({
        name: CHUNK_QUEUE_JOB_NAME,
        data: { jobId: chunk.jobId, chunkId: chunk.chunkId },
        opts: {
          jobId: this.buildChunkQueueJobId(chunk.chunkId),
          attempts: chunk.maxAttempts,
          backoff: { type: 'exponential', delay: 1000 },
        },
      })),
    );
  }

  /**
   * Builds a stable BullMQ custom job id for one chunk.
   *
   * Phase 2 mapping:
   * - Tools: BullMQ uses this id to avoid duplicate queue entries.
   * - Guardrails: avoids ':' because BullMQ reserves it internally and rejects
   *   custom ids that contain that character.
   */
  private buildChunkQueueJobId(chunkId: string): string {
    return `chunk-${chunkId}`;
  }

  /**
   * Validates the external job input before any durable execution state exists.
   *
   * If this fails, no Job or ExecutionPlan is created. Once a plan exists, the
   * matching VALIDATE_INPUT step can truthfully be marked as DONE.
   */
  private validateCreateJobInput(text: string): void {
    if (typeof text !== 'string' || text.trim().length === 0) {
      throw new BadRequestException('text is required');
    }
  }

  private chunkText(text: string, maxChars: number): string[] {
    const normalized = text.replace(/\r\n/g, '\n').trim();
    if (!normalized) return [];

    const paragraphs = normalized
      .split(/\n\s*\n/)
      .map((paragraph) => paragraph.trim())
      .filter(Boolean);

    const chunks: string[] = [];
    let current = '';

    for (const paragraph of paragraphs) {
      if (this.canAppend(current, paragraph, maxChars)) {
        current = this.appendBlock(current, paragraph);
        continue;
      }

      if (current) {
        chunks.push(current);
        current = '';
      }

      if (paragraph.length <= maxChars) {
        current = paragraph;
        continue;
      }

      chunks.push(...this.splitLongParagraph(paragraph, maxChars));
    }

    if (current) {
      chunks.push(current);
    }

    return chunks;
  }

  private splitLongParagraph(paragraph: string, maxChars: number): string[] {
    const sentences = paragraph
      .match(/[^.!?]+[.!?]+|\S.+$/g)
      ?.map((sentence) => sentence.trim())
      .filter(Boolean) ?? [paragraph];

    return this.packUnits(sentences, maxChars);
  }

  private packUnits(units: string[], maxChars: number): string[] {
    const chunks: string[] = [];
    let current = '';

    for (const unit of units) {
      if (unit.length > maxChars) {
        if (current) {
          chunks.push(current);
          current = '';
        }

        chunks.push(...this.splitByWords(unit, maxChars));
        continue;
      }

      if (this.canAppend(current, unit, maxChars)) {
        current = this.appendBlock(current, unit);
      } else {
        if (current) chunks.push(current);
        current = unit;
      }
    }

    if (current) chunks.push(current);

    return chunks;
  }

  private splitByWords(text: string, maxChars: number): string[] {
    const chunks: string[] = [];
    const words = text.split(/\s+/).filter(Boolean);
    let current = '';

    for (const word of words) {
      const candidate = current ? `${current} ${word}` : word;

      if (candidate.length <= maxChars) {
        current = candidate;
        continue;
      }

      if (current) {
        chunks.push(current);
      }

      current = word;
    }

    if (current) {
      chunks.push(current);
    }

    return chunks;
  }

  private canAppend(current: string, next: string, maxChars: number): boolean {
    if (!current) return true;
    return `${current}\n\n${next}`.length <= maxChars;
  }

  private appendBlock(current: string, next: string): string {
    return current ? `${current}\n\n${next}` : next;
  }
}
