import { Processor, WorkerHost } from '@nestjs/bullmq';
import { Job as BullJob } from 'bullmq';

import {
  JOB_SYNTHESIS_JOB_NAME,
  JOB_SYNTHESIS_QUEUE_NAME,
} from './job-synthesis.constants';
import { JobSynthesisService } from './job-synthesis.service';

interface JobSynthesisData {
  jobId: string;
}

/**
 * BullMQ worker entrypoint for final job summary synthesis.
 *
 * Phase 2 mapping:
 * - Workflow: runs the reduce/final-summary step after chunk processing.
 * - Tools: BullMQ retries synthesis independently from chunk jobs.
 * - Orchestrator: delegates final synthesis behavior to JobSynthesisService.
 * - Guardrails: final synthesis retries do not reprocess completed chunks.
 */
@Processor(JOB_SYNTHESIS_QUEUE_NAME)
export class JobSynthesisProcessor extends WorkerHost {
  constructor(private readonly synthesisService: JobSynthesisService) {
    super();
  }

  /**
   * Processes exactly one job-level synthesis task.
   *
   * Phase 2 mapping:
   * - Tools: receives a dedicated synthesis queue job.
   * - Memory: the service verifies durable job/chunk state before provider use.
   */
  async process(job: BullJob<JobSynthesisData>): Promise<void> {
    if (job.name !== JOB_SYNTHESIS_JOB_NAME) return;

    await this.synthesisService.processQueuedJobSynthesis(job.data.jobId);
  }
}
