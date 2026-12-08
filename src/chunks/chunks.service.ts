import { InjectQueue } from '@nestjs/bullmq';
import { Injectable } from '@nestjs/common';
import { InjectRepository } from '@nestjs/typeorm';
import { Queue } from 'bullmq';
import { Repository } from 'typeorm';

import { AiService } from '../ai/ai.service';
import { AIResponse } from '../ai/ai.interface';
import { Job } from '../jobs/entities/job.entity';
import { DEFAULT_JOB_SYNTHESIS_MAX_ATTEMPTS, JOB_SYNTHESIS_JOB_NAME, JOB_SYNTHESIS_QUEUE_NAME } from '../jobs/job-synthesis.constants';
import { PlannerService } from '../workflows/planner.service';
import { Chunk } from './entities/chunk.entity';

import { CHUNK_LEASE_MS, ChunkExecutionResult } from './chunks.types';
const RETRYABLE_FAILURE_MESSAGE = 'Job has retryable failed chunks; waiting for retry';
const EXHAUSTED_FAILURE_MESSAGE = 'One or more chunks exhausted retry attempts';

interface FinalizedJobState {
  job: Job;
  hasRetryableFailures: boolean;
}

/**
 * Coordinates retry-safe chunk execution and parent-job finalization.
 *
 * Phase 2 mapping:
 * - Workflow: advances chunk summarization steps and queues final synthesis.
 * - Orchestrator: gives ChunksProcessor chunk-level actions and event-safe
 *   finalization helpers.
 * - Memory: uses Postgres job/chunk rows as the source of truth.
 * - State Machine: owns chunk transitions and moves completed jobs to synthesis.
 * - Guardrails: skips completed chunks and never completes a job before final
 *   synthesis succeeds.
 */
@Injectable()
export class ChunksService {
  constructor(
    @InjectRepository(Job) private readonly jobRepo: Repository<Job>,
    @InjectRepository(Chunk) private readonly chunkRepo: Repository<Chunk>,
    @InjectQueue(JOB_SYNTHESIS_QUEUE_NAME)
    private readonly jobSynthesisQueue: Queue,
    private readonly aiService: AiService,
    private readonly plannerService: PlannerService,
  ) {}

  /**
   * Processes one delivery and returns its execution outcome.
   *
   * Phase 2 mapping:
   * - Tools: aligns BullMQ attempts with one durable chunk unit.
   * - Memory: the chunk row still decides whether work is safe to run.
   * - State Machine: a failed result remains failed in Postgres before the
   *   error is rethrown to BullMQ.
   * - Guardrails: duplicate queue deliveries become no-ops for completed chunks.
   */
  async processQueuedChunk(chunkId: string): Promise<ChunkExecutionResult> {
    return this.processChunkSafely(chunkId);
  }

  /**
   * Recalculates the parent job for a chunk-level queue event.
   *
   * Phase 2 mapping:
   * - Orchestrator: lets BullMQ lifecycle listeners finalize the parent job.
   * - Memory: loads the chunk->job relationship from Postgres.
   * - Guardrails: finalization still derives status from all chunks, not from
   *   the queue event alone.
   */
  async finalizeJobForChunk(chunkId: string): Promise<FinalizedJobState> {
    const chunk = await this.chunkRepo.findOne({
      where: { id: chunkId },
      relations: ['job'],
    });

    if (!chunk) {
      throw new Error(`Chunk ${chunkId} not found`);
    }

    return this.finalizeJobStatus(chunk.job.id);
  }

  /**
   * Processes one chunk only after acquiring ownership.
   *
   * Phase 2 mapping:
   * - Tools: calls the configured AI provider only after the DB claim succeeds.
   * - Memory: Postgres atomically grants execution ownership.
   * - State Machine: pending/failed -> running. Recovery is independent.
   * - Guardrails: duplicate workers that do not receive a claimed row become
   *   no-ops, so they do not call the provider or duplicate token usage.
   */
  async processChunkSafely(chunkId: string): Promise<ChunkExecutionResult> {
    const chunk = await this.claimChunkForProcessing(chunkId);
    if (!chunk) return { outcome: 'SKIPPED' };

    const claimedChunk = await this.ensureChunkJob(chunk);
    if (claimedChunk.status !== 'running' || claimedChunk.claimVersion !== chunk.claimVersion) {
      return { outcome: 'SKIPPED' };
    }
    await this.plannerService.markStepRunning(claimedChunk.job.id, 'PROCESS_UNITS', this.jobRepo.manager, { chunkId: claimedChunk.id });
    const ownsLease = await this.chunkRepo
      .createQueryBuilder('chunk')
      .where('chunk.id = :id', { id: chunk.id })
      .andWhere('chunk.status = :status', { status: 'running' })
      .andWhere('chunk.claimVersion = :version', { version: chunk.claimVersion })
      .andWhere('chunk.leaseExpiresAt > clock_timestamp()')
      .getExists();
    if (!ownsLease) return { outcome: 'SKIPPED' };

    let response: AIResponse;
    try {
      response = await this.aiService.generate({
        prompt: `Summarize this:\n${claimedChunk.content}`,
        maxTokens: 500,
      });
    } catch (error) {
      return this.markChunkFailed(chunk, error);
    }
    return this.markChunkCompleted(chunk, response);
  }

  /**
   * Recalculates chunk progress and queues final synthesis when ready.
   *
   * Phase 2 mapping:
   * - Workflow: determines whether chunk processing is done.
   * - Memory: derives aggregate chunk totals from completed chunks.
   * - Evaluation: exposes truthful progress for status endpoints and tests.
   * - Guardrails: never marks a job completed until final synthesis succeeds.
   */
  async finalizeJobStatus(jobId: string): Promise<FinalizedJobState> {
    const job = await this.jobRepo.findOne({
      where: { id: jobId },
      relations: ['chunks'],
    });

    if (!job) {
      throw new Error(`Job ${jobId} not found`);
    }

    const chunks = [...job.chunks].sort((a, b) => a.index - b.index);
    const completedChunks = chunks.filter((chunk) => chunk.status === 'completed');
    const failedChunks = chunks.filter((chunk) => chunk.status === 'failed');
    const hasRetryableFailures = failedChunks.some((chunk) => chunk.attempts < chunk.maxAttempts);
    const hasExhaustedFailures = failedChunks.some((chunk) => chunk.attempts >= chunk.maxAttempts);

    job.totalChunks = chunks.length;
    job.completedChunks = completedChunks.length;
    job.totalInputTokens = completedChunks.reduce((total, chunk) => total + chunk.inputTokens, 0);
    job.totalOutputTokens = completedChunks.reduce((total, chunk) => total + chunk.outputTokens, 0);
    const allChunksCompleted = job.totalChunks > 0 && chunks.length === job.totalChunks && completedChunks.length === job.totalChunks;

    if (allChunksCompleted) {
      await this.plannerService.markStepDone(jobId, 'PROCESS_UNITS', this.jobRepo.manager, { completedChunks: completedChunks.length });
      await this.applySynthesizingJobState(job);
    } else if (hasExhaustedFailures) {
      await this.plannerService.markStepFailed(jobId, 'PROCESS_UNITS', this.jobRepo.manager, EXHAUSTED_FAILURE_MESSAGE);
      this.applyFailedJobState(job, EXHAUSTED_FAILURE_MESSAGE);
      await this.plannerService.markStepFailed(jobId, 'FINALIZE', this.jobRepo.manager, EXHAUSTED_FAILURE_MESSAGE);
    } else {
      job.status = 'running';
      job.completedAt = null;
      job.failedAt = null;
      job.finalSummary = null;
      job.lastError = hasRetryableFailures ? RETRYABLE_FAILURE_MESSAGE : null;
    }

    await this.jobRepo.save(job);
    return { job, hasRetryableFailures };
  }

  /**
   * Atomically claims a retryable chunk for one worker.
   *
   * Phase 2 mapping:
   * - Memory: the database combines eligibility checking and claiming.
   * - State Machine: only pending/failed chunks with attempts left can move to
   *   running.
   * - Guardrails: if another worker already changed the row, RETURNING yields
   *   no chunk and the caller must not process provider work.
   */
  private async claimChunkForProcessing(chunkId: string): Promise<Chunk | null> {
    const result = await this.chunkRepo
      .createQueryBuilder()
      .update(Chunk)
      .set({
        status: 'running',
        attempts: () => '"attempts" + 1',
        claimVersion: () => '"claimVersion" + 1',
        startedAt: () => 'clock_timestamp()',
        leaseExpiresAt: () => `clock_timestamp() + interval '${CHUNK_LEASE_MS} milliseconds'`,
        nextRecoveryAt: null,
        failedAt: null,
        lastError: null,
      })
      .where('id = :chunkId', { chunkId })
      .andWhere('status IN (:...statuses)', {
        statuses: ['pending', 'failed'],
      })
      .andWhere('attempts < "maxAttempts"')
      .returning('*')
      .execute();

    return this.getReturnedChunk(result.raw as unknown);
  }

  /**
   * Safely extracts the first returned row from TypeORM's untyped raw result.
   *
   * Phase 2 mapping:
   * - Memory: normalizes the database result into a typed chunk entity shape.
   * - Guardrails: treats malformed or empty RETURNING results as a missed claim
   *   instead of indexing into an unsafe any value.
   */
  private getReturnedChunk(rawResult: unknown): Chunk | null {
    if (!Array.isArray(rawResult) || rawResult.length === 0) {
      return null;
    }

    const [firstRow] = rawResult as unknown[];
    return firstRow ? (firstRow as Chunk) : null;
  }

  /**
   * Loads the chunk and its parent relation.
   *
   * Phase 2 mapping:
   * - Memory: loads the durable chunk state.
   * - Guardrails: completed, exhausted, or already-running chunks become safe
   *   no-ops for this worker.
   */
  private async loadChunkWithJob(chunkId: string): Promise<Chunk> {
    const chunk = await this.chunkRepo.findOne({
      where: { id: chunkId },
      relations: ['job'],
    });

    if (!chunk) {
      throw new Error(`Chunk ${chunkId} not found`);
    }

    return chunk;
  }

  /**
   * Claimed rows returned from an atomic UPDATE may not include relations.
   * Runtime plan tracking needs the parent job id, so load it when missing.
   */
  private async ensureChunkJob(chunk: Chunk): Promise<Chunk> {
    if (chunk.job?.id) {
      return chunk;
    }

    return this.loadChunkWithJob(chunk.id);
  }

  private async markChunkCompleted(chunk: Chunk, response: AIResponse): Promise<ChunkExecutionResult> {
    const result = await this.chunkRepo
      .createQueryBuilder()
      .update(Chunk)
      .set({
        summary: response.content,
        inputTokens: response.inputTokens,
        outputTokens: response.outputTokens,
        status: 'completed',
        nextRecoveryAt: null,
        completedAt: () => 'clock_timestamp()',
        leaseExpiresAt: null,
        failedAt: null,
        lastError: null,
      })
      .where('id = :chunkId', { chunkId: chunk.id })
      .andWhere('status = :status', { status: 'running' })
      .andWhere('"claimVersion" = :claimVersion', { claimVersion: chunk.claimVersion })
      .andWhere('"leaseExpiresAt" > clock_timestamp()')
      .execute();

    return result.affected === 1 ? { outcome: 'COMPLETED' } : { outcome: 'SKIPPED' };
  }

  private async markChunkFailed(chunk: Chunk, error: unknown): Promise<ChunkExecutionResult> {
    const result = await this.chunkRepo
      .createQueryBuilder()
      .update(Chunk)
      .set({
        status: 'failed',
        nextRecoveryAt: () => "clock_timestamp() + interval '1 minute'",
        failedAt: () => 'clock_timestamp()',
        leaseExpiresAt: null,
        lastError: this.toErrorMessage(error),
      })
      .where('id = :chunkId', { chunkId: chunk.id })
      .andWhere('status = :status', { status: 'running' })
      .andWhere('"claimVersion" = :claimVersion', { claimVersion: chunk.claimVersion })
      .andWhere('"leaseExpiresAt" > clock_timestamp()')
      .execute();

    return result.affected === 1
      ? { outcome: 'FAILED', error: this.toErrorMessage(error), exhausted: chunk.attempts >= chunk.maxAttempts }
      : { outcome: 'SKIPPED' };
  }

  private async applySynthesizingJobState(job: Job): Promise<void> {
    if (job.status === 'completed' && job.finalSummary) return;

    if (job.status === 'failed' && job.synthesisAttempts >= job.synthesisMaxAttempts) {
      return;
    }

    job.status = 'synthesizing';
    job.finalSummary = null;
    job.completedAt = null;
    job.failedAt = null;
    job.lastError = null;
    job.synthesisMaxAttempts ||= DEFAULT_JOB_SYNTHESIS_MAX_ATTEMPTS;

    await this.enqueueJobSynthesis(job.id, job.synthesisMaxAttempts);
  }

  private async enqueueJobSynthesis(jobId: string, maxAttempts: number): Promise<void> {
    await this.jobSynthesisQueue.add(
      JOB_SYNTHESIS_JOB_NAME,
      { jobId },
      {
        jobId: this.buildJobSynthesisQueueJobId(jobId),
        attempts: maxAttempts,
        backoff: { type: 'exponential', delay: 1000 },
      },
    );
  }

  private buildJobSynthesisQueueJobId(jobId: string): string {
    return `synthesis-${jobId}`;
  }

  private applyFailedJobState(job: Job, message: string): void {
    job.status = 'failed';
    job.finalSummary = null;
    job.completedAt = null;
    job.failedAt = new Date();
    job.lastError = message;
  }

  private toErrorMessage(error: unknown): string {
    if (error instanceof Error) {
      return error.message;
    }

    return String(error);
  }
}
