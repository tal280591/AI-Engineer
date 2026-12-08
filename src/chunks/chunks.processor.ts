import { OnWorkerEvent, Processor, WorkerHost } from '@nestjs/bullmq';
import { Job as BullJob, UnrecoverableError, DelayedError } from 'bullmq';

import { ChunksService } from './chunks.service';

const CHUNK_QUEUE_JOB_NAME = 'analyze-chunk';

interface AnalyzeChunkJobData {
  jobId: string;
  chunkId: string;
}

/**
 * BullMQ worker entrypoint for chunk analysis jobs.
 *
 * Phase 2 mapping:
 * - Workflow: advances one chunk step in the document-analysis workflow.
 * - Tools: BullMQ retries one chunk at a time.
 * - Orchestrator: this processor handles chunk queue lifecycle events.
 * - Memory: delegates durable state changes to ChunksService.
 * - Guardrails: lifecycle events finalize the parent job from DB state instead
 *   of trusting the queue event as the source of truth.
 */
@Processor('analysis')
export class ChunksProcessor extends WorkerHost {
  constructor(private readonly chunksService: ChunksService) {
    super();
  }

  /**
   * Processes exactly one chunk queue job.
   *
   * Phase 2 mapping:
   * - Workflow: runs one chunk analysis step.
   * - Tools: throws failed chunk work back to BullMQ attempts/backoff.
   * - Memory: the chunks service reads and writes durable chunk state.
   */
  async process(job: BullJob<AnalyzeChunkJobData>, token?: string) {
    if (job.name !== CHUNK_QUEUE_JOB_NAME) return;

    if (job.id !== `chunk-${job.data.chunkId}`) {
      throw new UnrecoverableError('Invalid chunk delivery identity');
    }

    const result = await this.chunksService.processQueuedChunk(job.data.chunkId);
    if (result.outcome === 'DELAYED') {
      if (!token) throw new Error('Missing BullMQ lock token');
      await job.moveToDelayed(result.until, token);
      throw new DelayedError();
    }
    if (result.outcome === 'FAILED') {
      if (result.exhausted) throw new UnrecoverableError(result.error);
      throw new Error(result.error);
    }
  }

  /**
   * Finalizes the parent job after a chunk queue job completes.
   *
   * Phase 2 mapping:
   * - Orchestrator: responds to BullMQ's completed event.
   * - Evaluation: recalculates user-visible job progress after each chunk.
   * - Guardrails: completion is derived from all chunk rows, not this event alone.
   */
  @OnWorkerEvent('completed')
  async onCompleted(job: BullJob<AnalyzeChunkJobData>) {
    if (job.name !== CHUNK_QUEUE_JOB_NAME) return;

    await this.chunksService.finalizeJobForChunk(job.data.chunkId);
  }

  /**
   * Finalizes the parent job after a chunk queue job fails.
   *
   * Phase 2 mapping:
   * - Tools: observes BullMQ failure lifecycle for one chunk.
   * - Memory: failed chunk state has already been persisted by the chunks service.
   * - Guardrails: the parent job is marked failed only if chunk state says retry
   *   attempts are exhausted.
   */
  @OnWorkerEvent('failed')
  async onFailed(job: BullJob<AnalyzeChunkJobData> | undefined) {
    if (!job || job.name !== CHUNK_QUEUE_JOB_NAME) return;

    await this.chunksService.finalizeJobForChunk(job.data.chunkId);
  }
}
