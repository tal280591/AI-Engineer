import { BeforeApplicationShutdown, Inject, Injectable, Logger, OnApplicationBootstrap } from '@nestjs/common';
import { randomUUID } from 'node:crypto';
import { setTimeout as delay } from 'node:timers/promises';
import { OutboxEvent } from './entities/outbox-event.entity';
import { OutboxService } from './outbox.service';
import { OutboxHandlerRegistry } from './outbox-handler.registry';
import { OutboxHandler } from './outbox-handler.interface';
import { OUTBOX_DISPATCHER_OPTIONS, OutboxDispatcherOptions } from './outbox-dispatcher.options';
import { FailureType, OutboxFailure, OutboxOwnership, OutboxEventType } from './outbox.types';

@Injectable()
export class OutboxDispatcher implements OnApplicationBootstrap, BeforeApplicationShutdown {
  private readonly logger = new Logger(OutboxDispatcher.name);
  private readonly dispatcherId = randomUUID();
  private readonly stopPolling = new AbortController();
  private readonly activeExecutions = new Set<Promise<void>>();
  private readonly controllers = new Set<AbortController>();
  private pollingTask?: Promise<void>;

  constructor(
    private readonly outboxService: OutboxService,
    private readonly registry: OutboxHandlerRegistry,
    @Inject(OUTBOX_DISPATCHER_OPTIONS)
    private readonly options: OutboxDispatcherOptions,
  ) {}

  onApplicationBootstrap(): void {
    if (!this.options.enabled) return;

    this.pollingTask = this.poll().catch((error: unknown) => {
      this.logger.error('Dispatcher polling stopped unexpectedly', this.errorMessage(error));
    });
  }

  async beforeApplicationShutdown(): Promise<void> {
    this.stopPolling.abort();
    if (!this.pollingTask) return;

    const deadline = new AbortController();
    try {
      const drained = this.pollingTask.then(async () => {
        await Promise.allSettled(this.activeExecutions);
        return true;
      });
      const expired = delay(this.options.shutdownTimeoutMs, false, { signal: deadline.signal });
      if (!(await Promise.race([drained, expired]))) {
        for (const controller of this.controllers) controller.abort();
        this.logger.warn('Shutdown deadline reached; unfinished claims will recover through lease expiration');
      }
    } finally {
      deadline.abort();
    }
  }

  private async poll(): Promise<void> {
    const { pollIntervalMs, maxPollIntervalMs, maxConcurrency, leaseDurationMs, eventType } = this.options;
    const signal = this.stopPolling.signal;
    let interval = pollIntervalMs;

    while (!signal.aborted) {
      const capacity = maxConcurrency - this.activeExecutions.size;
      if (capacity <= 0) {
        await this.waitForCapacity(signal);
        continue;
      }

      try {
        const types = [eventType, ...Object.values(OutboxEventType).filter((type) => type !== eventType)];
        const events: OutboxEvent[] = [];
        for (const type of types) {
          if (events.length >= capacity) break;
          events.push(...(await this.outboxService.claimEvents(this.dispatcherId, capacity - events.length, leaseDurationMs, type)));
        }
        if (signal.aborted) return;

        if (events.length) {
          for (const event of events) this.startExecution(event, this.registry.getHandler(event.eventType));
          interval = pollIntervalMs;
          continue;
        }
      } catch (error: unknown) {
        this.logger.error('Failed to claim outbox events', this.errorMessage(error));
      }

      interval = Math.min(interval * 2, maxPollIntervalMs);
      try {
        await delay(interval, undefined, { signal });
      } catch (error: unknown) {
        if (!signal.aborted) throw error;
      }
    }
  }

  private async waitForCapacity(signal: AbortSignal): Promise<void> {
    if (signal.aborted) return;

    let onAbort!: () => void;
    const stopped = new Promise<void>((resolve) => {
      onAbort = () => resolve();
      signal.addEventListener('abort', onAbort, { once: true });
    });

    try {
      await Promise.race([...this.activeExecutions, stopped]);
    } finally {
      signal.removeEventListener('abort', onAbort);
    }
  }

  private startExecution(event: OutboxEvent, handler: OutboxHandler): void {
    const controller = new AbortController();
    this.controllers.add(controller);
    const execution = this.execute(event, handler, controller)
      .catch((error: unknown) => {
        this.logger.error(`Failed to persist outcome for event ${event.id}`, this.errorMessage(error));
      })
      .finally(() => {
        this.activeExecutions.delete(execution);
        this.controllers.delete(controller);
      });

    this.activeExecutions.add(execution);
  }

  private async execute(event: OutboxEvent, handler: OutboxHandler, controller: AbortController): Promise<void> {
    const ownership: OutboxOwnership = {
      eventId: event.id,
      dispatcherId: this.dispatcherId,
      claimVersion: event.claimVersion,
    };

    const timer = setTimeout(() => controller.abort(), this.options.executionTimeoutMs);
    let failure: OutboxFailure | undefined;
    try {
      await handler.execute(event, controller.signal);
    } catch (error: unknown) {
      failure = {
        failureType: FailureType.UNKNOWN_OUTCOME,
        lastError: this.errorMessage(error),
      };
    } finally {
      clearTimeout(timer);
    }

    const result = failure ? await this.outboxService.markFailed(ownership, failure) : await this.outboxService.markPublished(ownership);

    if (result.outcome === 'REJECTED') {
      this.logger.warn(`Ownership lost for event ${event.id}; outcome not persisted`);
    }
  }

  private errorMessage(error: unknown): string {
    return error instanceof Error ? error.message : typeof error === 'string' ? error : 'Unknown error';
  }
}
