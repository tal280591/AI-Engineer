import { DataSource } from 'typeorm';
import { OutboxService } from '../outbox/outbox.service';
import { OutboxEventType } from '../outbox/outbox.types';
import { PlannerService } from './planner.service';
import { WorkflowOrchestratorService } from './workflow-orchestrator.service';

describe('WorkflowOrchestratorService', () => {
  const qb = { update: jest.fn(), set: jest.fn(), where: jest.fn(), andWhere: jest.fn(), execute: jest.fn() };
  const manager = { findOneOrFail: jest.fn(), find: jest.fn(), createQueryBuilder: () => qb };
  const outbox = { createEvent: jest.fn() };
  const planner = { markStepRunning: jest.fn(), markStepDone: jest.fn(), markStepFailed: jest.fn() };
  const service = new WorkflowOrchestratorService(
    { transaction: (fn: (m: typeof manager) => unknown) => fn(manager) } as unknown as DataSource,
    outbox as unknown as OutboxService,
    planner as unknown as PlannerService,
  );
  const completed = { status: 'completed', inputTokens: 8, outputTokens: 2 };
  beforeEach(() => {
    jest.resetAllMocks();
    for (const fn of [qb.update, qb.set, qb.where, qb.andWhere]) fn.mockReturnValue(qb);
    qb.execute.mockResolvedValue({ affected: 1 });
    manager.findOneOrFail.mockResolvedValue({ status: 'running', totalChunks: 2 });
    manager.find.mockResolvedValue([completed, completed]);
  });
  it('persists readiness and publication intent in the same transaction', async () => {
    await service.evaluate('job');
    expect(qb.set).toHaveBeenCalledWith(
      expect.objectContaining({ status: 'synthesis_pending', completedChunks: 2, totalInputTokens: 16, totalOutputTokens: 4 }),
    );
    expect(outbox.createEvent).toHaveBeenCalledWith(manager, { eventType: OutboxEventType.DISPATCH_SYNTHESIS, payload: { jobId: 'job' } });
    expect(planner.markStepDone).toHaveBeenCalledWith('job', 'PROCESS_UNITS', manager, { completedChunks: 2 });
  });
  it('keeps partial progress running without publication', async () => {
    manager.find.mockResolvedValue([completed, { status: 'pending' }]);
    await service.evaluate('job');
    expect(qb.set).toHaveBeenCalledWith(expect.objectContaining({ status: 'running', completedChunks: 1, totalInputTokens: 8 }));
    expect(outbox.createEvent).not.toHaveBeenCalled();
  });
  it('fails the parent on permanent chunk failure', async () => {
    manager.find.mockResolvedValue([completed, { status: 'failed' }]);
    await service.evaluate('job');
    expect(qb.set).toHaveBeenCalledWith(expect.objectContaining({ status: 'failed' }));
    expect(planner.markStepFailed).toHaveBeenCalledTimes(2);
    expect(outbox.createEvent).not.toHaveBeenCalled();
  });
  it('ignores repeated notification after readiness', async () => {
    manager.findOneOrFail.mockResolvedValue({ status: 'synthesis_pending' });
    await service.evaluate('job');
    expect(qb.execute).not.toHaveBeenCalled();
    expect(outbox.createEvent).not.toHaveBeenCalled();
  });
  it('does not publish after a rejected transition', async () => {
    qb.execute.mockResolvedValue({ affected: 0 });
    await service.evaluate('job');
    expect(outbox.createEvent).not.toHaveBeenCalled();
  });
});
