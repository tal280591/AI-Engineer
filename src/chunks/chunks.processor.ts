import { Processor, WorkerHost } from '@nestjs/bullmq';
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

}
