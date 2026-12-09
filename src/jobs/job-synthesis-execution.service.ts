import { Injectable } from '@nestjs/common';
import { InjectRepository } from '@nestjs/typeorm';
import { randomUUID } from 'node:crypto';
import { EntityManager, Repository } from 'typeorm';
import { Job } from './entities/job.entity';
import { AIResponse } from '../ai/ai.interface';
import { PlannerService } from '../workflows/planner.service';

@Injectable()
export class JobSynthesisExecutionService {
  constructor(
    @InjectRepository(Job) private readonly repo: Repository<Job>,
    private readonly planner: PlannerService,
  ) {}

  async claim(id: string): Promise<Job | null> {
    return this.repo.manager.transaction(async (manager) => {
      const result = await manager
        .createQueryBuilder()
        .update(Job)
        .set({
          status: 'synthesizing',
          synthesisAttempts: () => '"synthesisAttempts" + 1',
          synthesisExecutionToken: randomUUID(),
          synthesisStartedAt: () => 'clock_timestamp()',
          synthesisLeaseExpiresAt: () => "clock_timestamp() + interval '60 seconds'",
          synthesisNextAttemptAt: null,
          synthesisFailedAt: null,
        })
        .where('id = :id', { id })
        .andWhere('"synthesisAttempts" < "synthesisMaxAttempts"')
        .andWhere(
          `((status = 'synthesis_pending' AND "synthesisNextAttemptAt" <= clock_timestamp())
          OR (status = 'synthesizing' AND "synthesisLeaseExpiresAt" <= clock_timestamp()))`,
        )
        .returning('*')
        .execute();
      const job = (result.raw as Job[])[0];
      if (!job) return null;
      await this.planner.markStepRunning(id, 'COMBINE_RESULTS', manager);
      return job;
    });
  }

  inspect(id: string) {
    return this.repo.findOneBy({ id });
  }

  loadChunks(id: string) {
    return this.repo.findOneOrFail({ where: { id }, relations: ['chunks'] });
  }

  private owned(manager: EntityManager, id: string, token: string) {
    return manager
      .createQueryBuilder()
      .update(Job)
      .where('id = :id', { id })
      .andWhere("status = 'synthesizing'")
      .andWhere('"synthesisExecutionToken" = :token', { token })
      .andWhere('"synthesisLeaseExpiresAt" > clock_timestamp()');
  }

  async complete(job: Job, response: AIResponse): Promise<boolean> {
    return this.repo.manager.transaction(async (manager) => {
      const result = await this.owned(manager, job.id, job.synthesisExecutionToken!)
        .set({
          status: 'completed',
          finalSummary: response.content,
          finalSummaryInputTokens: response.inputTokens,
          finalSummaryOutputTokens: response.outputTokens,
          totalInputTokens: job.totalInputTokens + response.inputTokens,
          totalOutputTokens: job.totalOutputTokens + response.outputTokens,
          completedAt: () => 'clock_timestamp()',
          synthesisCompletedAt: () => 'clock_timestamp()',
          synthesisExecutionToken: null,
          synthesisLeaseExpiresAt: null,
          synthesisNextAttemptAt: null,
          synthesisLastError: null,
          lastError: null,
          failedAt: null,
          synthesisFailedAt: null,
        })
        .execute();
      if (result.affected !== 1) return false;
      await this.planner.markStepDone(job.id, 'COMBINE_RESULTS', manager);
      await this.planner.markStepDone(job.id, 'FINALIZE', manager);
      return true;
    });
  }

  async fail(job: Job, error: string, retryable: boolean): Promise<boolean> {
    const retry = retryable && job.synthesisAttempts < job.synthesisMaxAttempts;
    const delay = Math.min(30000, 1000 * 2 ** Math.min(job.synthesisAttempts - 1, 5));
    return this.repo.manager.transaction(async (manager) => {
      const result = await this.owned(manager, job.id, job.synthesisExecutionToken!)
        .set({
          status: retry ? 'synthesis_pending' : 'failed',
          synthesisExecutionToken: null,
          synthesisLeaseExpiresAt: null,
          synthesisNextAttemptAt: retry ? () => `clock_timestamp() + interval '${delay} milliseconds'` : null,
          synthesisLastError: error,
          lastError: error,
          synthesisFailedAt: retry ? null : () => 'clock_timestamp()',
          failedAt: retry ? null : () => 'clock_timestamp()',
        })
        .execute();
      if (result.affected !== 1) return false;
      if (!retry) await this.failSteps(manager, job.id, error);
      return true;
    });
  }

  async expireExhausted(id: string): Promise<void> {
    await this.repo.manager.transaction(async (manager) => {
      const error = 'Final synthesis ownership lease expired';
      const result = await manager
        .createQueryBuilder()
        .update(Job)
        .set({
          status: 'failed',
          synthesisExecutionToken: null,
          synthesisLeaseExpiresAt: null,
          synthesisNextAttemptAt: null,
          synthesisLastError: error,
          lastError: error,
          failedAt: () => 'clock_timestamp()',
          synthesisFailedAt: () => 'clock_timestamp()',
        })
        .where('id = :id', { id })
        .andWhere("status = 'synthesizing'")
        .andWhere('"synthesisLeaseExpiresAt" <= clock_timestamp()')
        .andWhere('"synthesisAttempts" >= "synthesisMaxAttempts"')
        .execute();
      if (result.affected === 1) await this.failSteps(manager, id, error);
    });
  }

  private async failSteps(manager: EntityManager, id: string, error: string) {
    await this.planner.markStepFailed(id, 'COMBINE_RESULTS', manager, error);
    await this.planner.markStepFailed(id, 'FINALIZE', manager, error);
  }
}
