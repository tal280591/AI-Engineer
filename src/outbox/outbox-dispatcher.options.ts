import { OutboxEventType } from './outbox.types';

export interface OutboxDispatcherOptions {
  enabled: boolean;
  eventTypes: OutboxEventType[];
  maxConcurrency: number;
  pollIntervalMs: number;
  maxPollIntervalMs: number;
  leaseDurationMs: number;
  executionTimeoutMs: number;
  shutdownTimeoutMs: number;
}

export const OUTBOX_DISPATCHER_OPTIONS = Symbol('OUTBOX_DISPATCHER_OPTIONS');

export function validateDispatcherOptions(options: OutboxDispatcherOptions): OutboxDispatcherOptions {
  if (typeof options.enabled !== 'boolean') throw new Error('enabled must be a boolean');
  if (
    !Array.isArray(options.eventTypes) ||
    !options.eventTypes.length ||
    options.eventTypes.some((type) => !Object.values(OutboxEventType).includes(type))
  ) {
    throw new Error('eventTypes must contain supported outbox event types');
  }
  if (new Set(options.eventTypes).size !== options.eventTypes.length) throw new Error('eventTypes must be unique');
  for (const key of [
    'maxConcurrency',
    'pollIntervalMs',
    'maxPollIntervalMs',
    'leaseDurationMs',
    'executionTimeoutMs',
    'shutdownTimeoutMs',
  ] as const) {
    const value = options[key];
    if (!Number.isSafeInteger(value) || value < 1 || value > 2147483647)
      throw new Error(`${key} must be a positive integer within the supported range`);
  }
  if (options.maxPollIntervalMs < options.pollIntervalMs) throw new Error('maxPollIntervalMs must be >= pollIntervalMs');
  if (options.leaseDurationMs <= options.executionTimeoutMs) throw new Error('leaseDurationMs must exceed executionTimeoutMs');
  return { ...options, eventTypes: [...options.eventTypes] };
}
