import { Queue } from 'bullmq';
import { Repository } from 'typeorm';
import { Chunk } from '../chunks/entities/chunk.entity';
import { OutboxEvent } from '../outbox/entities/outbox-event.entity';
import { OutboxEventType } from '../outbox/outbox.types';
import { DispatchChunksHandler } from './dispatch-chunks.handler';

describe('DispatchChunksHandler', () => {
  const jobId = 'job-1';
  const event = Object.assign(new OutboxEvent(), {
    eventType: OutboxEventType.DISPATCH_CHUNKS,
    payload: { jobId },
  });
  const chunks = [
    Object.assign(new Chunk(), { id: 'chunk-1', maxAttempts: 3 }),
    Object.assign(new Chunk(), { id: 'chunk-2', maxAttempts: 5 }),
  ];
  const find = jest.fn<Promise<Chunk[]>, Parameters<Repository<Chunk>['find']>>();
  const addBulk = jest.fn<ReturnType<Queue['addBulk']>, Parameters<Queue['addBulk']>>();
  let handler: DispatchChunksHandler;
  let controller: AbortController;

  beforeEach(() => {
    jest.resetAllMocks();
    find.mockResolvedValue(chunks);
    addBulk.mockResolvedValue([]);
    handler = new DispatchChunksHandler({ find } as unknown as Repository<Chunk>, { addBulk } as unknown as Queue);
    controller = new AbortController();
  });

  it('retrieves persisted chunks and publishes jobs with stable IDs and retry settings', async () => {
    await handler.execute(event, controller.signal);

    expect(find).toHaveBeenCalledWith({
      where: { job: { id: jobId } },
      select: { id: true, maxAttempts: true },
    });
    expect(addBulk).toHaveBeenCalledTimes(1);
    expect(addBulk).toHaveBeenCalledWith([
      {
        name: 'analyze-chunk',
        data: { jobId, chunkId: 'chunk-1' },
        opts: { jobId: 'chunk-chunk-1', attempts: 3, backoff: { type: 'exponential', delay: 1000 } },
      },
      {
        name: 'analyze-chunk',
        data: { jobId, chunkId: 'chunk-2' },
        opts: { jobId: 'chunk-chunk-2', attempts: 5, backoff: { type: 'exponential', delay: 1000 } },
      },
    ]);
  });

  it.each([{}, { jobId: 123 }, { jobId: ' ' }])('rejects an invalid payload: %j', async (payload) => {
    const invalidEvent = Object.assign(new OutboxEvent(), { payload });

    await expect(handler.execute(invalidEvent, controller.signal)).rejects.toThrow('DISPATCH_CHUNKS requires a valid jobId');
    expect(find).not.toHaveBeenCalled();
    expect(addBulk).not.toHaveBeenCalled();
  });

  it('rejects an event with no persisted chunks', async () => {
    find.mockResolvedValueOnce([]);

    await expect(handler.execute(event, controller.signal)).rejects.toThrow(`No chunks found for job ${jobId}`);
    expect(addBulk).not.toHaveBeenCalled();
  });

  it('does not query or publish if cancellation was already requested', async () => {
    controller.abort(new Error('Cancelled'));

    await expect(handler.execute(event, controller.signal)).rejects.toThrow('Cancelled');
    expect(find).not.toHaveBeenCalled();
    expect(addBulk).not.toHaveBeenCalled();
  });

  it('does not publish if cancellation occurs during chunk retrieval', async () => {
    find.mockImplementationOnce(() => {
      controller.abort(new Error('Cancelled'));
      return Promise.resolve(chunks);
    });

    await expect(handler.execute(event, controller.signal)).rejects.toThrow('Cancelled');
    expect(find).toHaveBeenCalledTimes(1);
    expect(addBulk).not.toHaveBeenCalled();
  });

  it('propagates a database failure without publishing', async () => {
    const error = new Error('Database unavailable');
    find.mockRejectedValueOnce(error);

    await expect(handler.execute(event, controller.signal)).rejects.toBe(error);
    expect(addBulk).not.toHaveBeenCalled();
  });

  it('propagates a publication failure to the dispatcher', async () => {
    const error = new Error('Queue unavailable');
    addBulk.mockRejectedValueOnce(error);

    await expect(handler.execute(event, controller.signal)).rejects.toBe(error);
    expect(addBulk).toHaveBeenCalledTimes(1);
  });

  it('preserves confirmed publication when cancellation occurs during addBulk', async () => {
    addBulk.mockImplementationOnce(() => {
      controller.abort(new Error('Cancelled'));
      return Promise.resolve([]);
    });

    await expect(handler.execute(event, controller.signal)).resolves.toBeUndefined();
    expect(controller.signal.aborted).toBe(true);
    expect(addBulk).toHaveBeenCalledTimes(1);
  });
});
