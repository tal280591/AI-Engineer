import { OutboxDispatcher } from './outbox-dispatcher.service';
import { OutboxDispatcherOptions } from './outbox-dispatcher.options';
import { OutboxService } from './outbox.service';
import { OutboxHandlerRegistry } from './outbox-handler.registry';
import { OutboxHandler } from './outbox-handler.interface';
import { OutboxEvent } from './entities/outbox-event.entity';
import { FailureType, OutboxEventType, OutboxTransitionResult } from './outbox.types';

jest.mock('node:timers/promises', () => ({
  setTimeout: (ms: number, value: unknown, options: { signal: AbortSignal }) =>
    new Promise<unknown>((resolve, reject) => {
      const signal = options.signal;
      if (signal.aborted) {
        reject(signal.reason as Error);
        return;
      }

      const onAbort = () => {
        clearTimeout(timer);
        reject(signal.reason as Error);
      };
      const timer = setTimeout(() => {
        signal.removeEventListener('abort', onAbort);
        resolve(value);
      }, ms);
      signal.addEventListener('abort', onAbort, { once: true });
    }),
}));

describe('OutboxDispatcher', () => {
  const options: OutboxDispatcherOptions = {
    enabled: true,
    eventType: OutboxEventType.DISPATCH_CHUNKS,
    maxConcurrency: 1,
    pollIntervalMs: 10,
    maxPollIntervalMs: 80,
    leaseDurationMs: 1000,
    executionTimeoutMs: 100,
    shutdownTimeoutMs: 200,
  };

  const event = Object.assign(new OutboxEvent(), { id: 'event-1', claimVersion: 1, eventType: OutboxEventType.CHUNK_TERMINATED });
  const claimEvents = jest.fn<ReturnType<OutboxService['claimEvents']>, Parameters<OutboxService['claimEvents']>>();
  const markPublished = jest.fn<Promise<OutboxTransitionResult>, Parameters<OutboxService['markPublished']>>();
  const markFailed = jest.fn<Promise<OutboxTransitionResult>, Parameters<OutboxService['markFailed']>>();
  const execute = jest.fn<Promise<void>, Parameters<OutboxHandler['execute']>>();
  let dispatcher: OutboxDispatcher;

  beforeEach(() => {
    jest.useFakeTimers();
    jest.resetAllMocks();
    claimEvents.mockResolvedValue([]).mockResolvedValueOnce([event]);
    markPublished.mockResolvedValue({ outcome: 'APPLIED' });
    markFailed.mockResolvedValue({ outcome: 'APPLIED' });
    execute.mockResolvedValue(undefined);

    const service = { claimEvents, markPublished, markFailed } as unknown as OutboxService;
    const registry = { getHandler: () => ({ execute }) } as unknown as OutboxHandlerRegistry;
    dispatcher = new OutboxDispatcher(service, registry, options);
  });

  afterEach(async () => {
    try {
      const shutdown = dispatcher.beforeApplicationShutdown();
      await jest.advanceTimersByTimeAsync(options.shutdownTimeoutMs);
      await shutdown;
    } finally {
      jest.useRealTimers();
    }
  });

  it('persists successful publication with the claimed ownership', async () => {
    dispatcher.onApplicationBootstrap();
    await jest.advanceTimersByTimeAsync(0);

    const [dispatcherId] = claimEvents.mock.calls[0];
    expect(claimEvents.mock.calls[0]).toEqual([dispatcherId, options.maxConcurrency, options.leaseDurationMs]);
    expect(markPublished).toHaveBeenCalledWith({ eventId: event.id, dispatcherId, claimVersion: event.claimVersion });
    expect(markFailed).not.toHaveBeenCalled();
  });

  it('persists a rejected handler execution as an unknown outcome', async () => {
    execute.mockRejectedValueOnce(new Error('Queue unavailable'));
    dispatcher.onApplicationBootstrap();
    await jest.advanceTimersByTimeAsync(0);

    expect(markFailed).toHaveBeenCalledTimes(1);
    expect(markFailed.mock.calls[0][1]).toEqual({ failureType: FailureType.UNKNOWN_OUTCOME, lastError: 'Queue unavailable' });
    expect(markPublished).not.toHaveBeenCalled();
  });

  it('retains capacity after cancellation and persists a late successful outcome', async () => {
    let complete!: () => void;
    execute.mockImplementationOnce(
      () =>
        new Promise<void>((resolve) => {
          complete = resolve;
        }),
    );
    dispatcher.onApplicationBootstrap();
    await jest.advanceTimersByTimeAsync(options.executionTimeoutMs);

    expect(execute.mock.calls[0][1].aborted).toBe(true);
    expect(claimEvents).toHaveBeenCalledTimes(1);
    expect(markPublished).not.toHaveBeenCalled();
    expect(markFailed).not.toHaveBeenCalled();

    complete();
    await jest.advanceTimersByTimeAsync(0);

    expect(markPublished).toHaveBeenCalledTimes(1);
    expect(markFailed).not.toHaveBeenCalled();
    expect(claimEvents).toHaveBeenCalledTimes(2);
  });

  it('does not attempt another transition after ownership rejection', async () => {
    markPublished.mockResolvedValueOnce({ outcome: 'REJECTED' });
    dispatcher.onApplicationBootstrap();
    await jest.advanceTimersByTimeAsync(0);

    expect(markPublished).toHaveBeenCalledTimes(1);
    expect(markFailed).not.toHaveBeenCalled();
  });

  it('backs off when no events are available', async () => {
    claimEvents.mockReset().mockResolvedValue([]);
    dispatcher.onApplicationBootstrap();
    await jest.advanceTimersByTimeAsync(19);
    expect(claimEvents).toHaveBeenCalledTimes(1);

    await jest.advanceTimersByTimeAsync(1);
    expect(claimEvents).toHaveBeenCalledTimes(2);

    await jest.advanceTimersByTimeAsync(39);
    expect(claimEvents).toHaveBeenCalledTimes(2);

    await jest.advanceTimersByTimeAsync(1);
    expect(claimEvents).toHaveBeenCalledTimes(3);
  });

  it('stops claiming and drains active execution during shutdown', async () => {
    let complete!: () => void;
    execute.mockImplementationOnce(
      () =>
        new Promise<void>((resolve) => {
          complete = resolve;
        }),
    );
    dispatcher.onApplicationBootstrap();
    await jest.advanceTimersByTimeAsync(0);

    const shutdown = dispatcher.beforeApplicationShutdown();
    complete();
    await shutdown;

    expect(markPublished).toHaveBeenCalledTimes(1);
    expect(claimEvents).toHaveBeenCalledTimes(1);
  });
});
