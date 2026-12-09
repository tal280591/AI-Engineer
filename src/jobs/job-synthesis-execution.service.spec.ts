import { Repository } from 'typeorm';
import { PlannerService } from '../workflows/planner.service';
import { Job } from './entities/job.entity';
import { JobSynthesisExecutionService } from './job-synthesis-execution.service';

describe('JobSynthesisExecutionService', () => {
  const qb = { update: jest.fn(), set: jest.fn(), where: jest.fn(), andWhere: jest.fn(), returning: jest.fn(), execute: jest.fn() };
  const manager = { createQueryBuilder: () => qb };
  const planner = { markStepRunning: jest.fn(), markStepDone: jest.fn(), markStepFailed: jest.fn() };
  const transaction = jest.fn((fn: (m: typeof manager) => unknown) => fn(manager));
  const service = new JobSynthesisExecutionService(
    { manager: { transaction } } as unknown as Repository<Job>,
    planner as unknown as PlannerService,
  );
  const job = Object.assign(new Job(), {
    id: 'job',
    synthesisExecutionToken: 'token',
    synthesisAttempts: 1,
    synthesisMaxAttempts: 3,
    totalInputTokens: 22,
    totalOutputTokens: 7,
  });
  const response = { content: 'summary', inputTokens: 9, outputTokens: 5 };
  beforeEach(() => {
    jest.clearAllMocks();
    for (const fn of [qb.update, qb.set, qb.where, qb.andWhere, qb.returning]) fn.mockReturnValue(qb);
    qb.execute.mockResolvedValue({ affected: 1, raw: [job] });
  });
  it('claims eligible work and marks the step in the same transaction', async () => {
    expect(await service.claim(job.id)).toBe(job);
    expect(qb.andWhere).toHaveBeenCalledWith('"synthesisAttempts" < "synthesisMaxAttempts"');
    expect(qb.andWhere).toHaveBeenCalledWith(expect.stringContaining('"synthesisLeaseExpiresAt" <= clock_timestamp()'));
    expect(planner.markStepRunning).toHaveBeenCalledWith(job.id, 'COMBINE_RESULTS', manager);
    expect(transaction).toHaveBeenCalledTimes(1);
  });
  it('does not update planner for a rejected claim', async () => {
    qb.execute.mockResolvedValue({ raw: [] });
    expect(await service.claim(job.id)).toBeNull();
    expect(planner.markStepRunning).not.toHaveBeenCalled();
  });
  it('propagates planner failure to the transaction boundary', async () => {
    planner.markStepRunning.mockRejectedValueOnce(new Error('planner unavailable'));
    await expect(service.claim(job.id)).rejects.toThrow('planner unavailable');
  });
  it('persists summary and token totals with terminal steps', async () => {
    expect(await service.complete(job, response)).toBe(true);
    expect(qb.set).toHaveBeenCalledWith(
      expect.objectContaining({
        status: 'completed',
        finalSummary: 'summary',
        totalInputTokens: 31,
        totalOutputTokens: 12,
        synthesisExecutionToken: null,
      }),
    );
    expect(planner.markStepDone).toHaveBeenCalledWith(job.id, 'COMBINE_RESULTS', manager);
    expect(planner.markStepDone).toHaveBeenCalledWith(job.id, 'FINALIZE', manager);
  });
  it('rejects stale ownership without planner updates', async () => {
    qb.execute.mockResolvedValue({ affected: 0 });
    expect(await service.complete(job, response)).toBe(false);
    expect(qb.andWhere).toHaveBeenCalledWith('"synthesisExecutionToken" = :token', { token: 'token' });
    expect(qb.andWhere).toHaveBeenCalledWith('"synthesisLeaseExpiresAt" > clock_timestamp()');
    expect(planner.markStepDone).not.toHaveBeenCalled();
  });
  it.each([
    [1, true, 'synthesis_pending'],
    [3, true, 'failed'],
    [1, false, 'failed'],
  ] as const)('attempt %i retryable %s becomes %s', async (attempts, retryable, status) => {
    expect(await service.fail({ ...job, synthesisAttempts: attempts }, 'error', retryable)).toBe(true);
    expect(qb.set).toHaveBeenCalledWith(expect.objectContaining({ status, synthesisExecutionToken: null, synthesisLeaseExpiresAt: null }));
    expect(planner.markStepFailed).toHaveBeenCalledTimes(status === 'failed' ? 2 : 0);
  });
  it('finalizes an expired last attempt', async () => {
    await service.expireExhausted(job.id);
    expect(qb.andWhere).toHaveBeenCalledWith('"synthesisAttempts" >= "synthesisMaxAttempts"');
    expect(planner.markStepFailed).toHaveBeenCalledTimes(2);
  });
});
