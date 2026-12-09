import { Injectable } from '@nestjs/common';
import { DataSource } from 'typeorm';
import { Job } from '../jobs/entities/job.entity';
import { Chunk } from '../chunks/entities/chunk.entity';
import { OutboxService } from '../outbox/outbox.service';
import { OutboxEventType } from '../outbox/outbox.types';
import { PlannerService } from './planner.service';

@Injectable()
export class WorkflowOrchestratorService {
  constructor(
    private readonly dataSource: DataSource,
    private readonly outbox: OutboxService,
    private readonly planner: PlannerService,
  ) {}

  async evaluate(jobId: string): Promise<void> {
    await this.dataSource.transaction(async (manager) => {
      const job = await manager.findOneOrFail(Job, { where: { id: jobId }, lock: { mode: 'pessimistic_write' } });
      if (job.status !== 'pending' && job.status !== 'running') return;
      const chunks = await manager.find(Chunk, { where: { job: { id: jobId } } });
      const completed = chunks.filter((chunk) => chunk.status === 'completed');
      const failed = chunks.some((chunk) => chunk.status === 'failed');
      const ready = job.totalChunks > 0 && completed.length === job.totalChunks && chunks.length === job.totalChunks;
      const status = failed ? 'failed' : ready ? 'synthesis_pending' : 'running';
      const error = failed ? 'One or more chunks permanently failed' : null;
      const result = await manager
        .createQueryBuilder()
        .update(Job)
        .set({
          status,
          synthesisNextAttemptAt: ready && !failed ? () => 'clock_timestamp()' : null,
          completedChunks: completed.length,
          totalInputTokens: completed.reduce((sum, chunk) => sum + chunk.inputTokens, 0),
          totalOutputTokens: completed.reduce((sum, chunk) => sum + chunk.outputTokens, 0),
          startedAt: job.startedAt ?? new Date(),
          lastError: error,
          failedAt: failed ? new Date() : null,
        })
        .where('id = :jobId', { jobId })
        .andWhere("status IN ('pending', 'running')")
        .execute();
      if (result.affected !== 1) return;
      if (failed) {
        await this.planner.markStepFailed(jobId, 'PROCESS_UNITS', manager, error);
        await this.planner.markStepFailed(jobId, 'FINALIZE', manager, error);
      } else if (ready) {
        await this.planner.markStepDone(jobId, 'PROCESS_UNITS', manager, { completedChunks: completed.length });
        await this.outbox.createEvent(manager, { eventType: OutboxEventType.DISPATCH_SYNTHESIS, payload: { jobId } });
      } else {
        await this.planner.markStepRunning(jobId, 'PROCESS_UNITS', manager);
      }
    });
  }
}
