import { OutboxService } from '../outbox/outbox.service';
import { Repository } from 'typeorm';
import { ChunkExecutionService } from './chunk-execution.service';
import { Chunk } from './entities/chunk.entity';

describe('ChunkExecutionService', () => {
  const qb = {
    update: jest.fn(),
    set: jest.fn(),
    where: jest.fn(),
    andWhere: jest.fn(),
    returning: jest.fn(),
    setParameter: jest.fn(),
    execute: jest.fn(),
  };
  const outbox = { createEvent: jest.fn() };
  const manager = { createQueryBuilder: () => qb, findOneOrFail: jest.fn() };
  const service = new ChunkExecutionService(
    {
      createQueryBuilder: () => qb,
      manager: { transaction: (fn: (m: typeof manager) => unknown) => fn(manager) },
    } as unknown as Repository<Chunk>,
    outbox as unknown as OutboxService,
  );
  beforeEach(() => {
    jest.resetAllMocks();
    manager.findOneOrFail.mockResolvedValue({ job: { id: 'job' } });
    for (const fn of [qb.update, qb.set, qb.where, qb.andWhere, qb.returning, qb.setParameter]) fn.mockReturnValue(qb);
  });

  it('claims only eligible rows with remaining attempts', async () => {
    qb.execute.mockResolvedValue({ raw: [] });
    expect(await service.claim('id')).toBeNull();
    expect(qb.andWhere).toHaveBeenCalledWith('attempts < "maxAttempts"');
    expect(qb.andWhere).toHaveBeenCalledWith(expect.stringContaining('"leaseExpiresAt" <= clock_timestamp()'));
    expect(qb.returning).toHaveBeenCalledWith('*');
  });

  it('rejects stale completion using token and lease predicates', async () => {
    qb.execute.mockResolvedValue({ affected: 0 });
    expect(await service.complete('id', 'old', { content: 'summary', inputTokens: 1, outputTokens: 1 })).toBe(false);
    expect(qb.andWhere).toHaveBeenCalledWith('"executionToken" = :token', { token: 'old' });
    expect(qb.andWhere).toHaveBeenCalledWith('"leaseExpiresAt" > clock_timestamp()');
  });

  it.each([
    [1, true, 'pending'],
    [3, true, 'failed'],
    [1, false, 'failed'],
  ] as const)('attempt %i retryable %s transitions to %s', async (attempts, retryable, status) => {
    qb.execute.mockResolvedValue({ affected: 1 });
    const chunk = Object.assign(new Chunk(), { id: 'id', executionToken: 'token', attempts, maxAttempts: 3 });
    expect(await service.fail(chunk, 'error', retryable)).toBe(true);
    expect(qb.set).toHaveBeenCalledWith(expect.objectContaining({ status, executionToken: null, leaseExpiresAt: null }));
    expect(outbox.createEvent).toHaveBeenCalledTimes(status === 'failed' ? 1 : 0);
  });

  it('finalizes expired last attempts conditionally', async () => {
    qb.execute.mockResolvedValue({ affected: 1 });
    expect(await service.expireExhausted('id')).toBe(true);
    expect(qb.andWhere).toHaveBeenCalledWith('attempts >= "maxAttempts"');
    expect(qb.andWhere).toHaveBeenCalledWith(expect.stringContaining('"leaseExpiresAt" <= clock_timestamp()'));
  });
});
