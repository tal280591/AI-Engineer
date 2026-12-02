export enum OutboxStatus {
  PENDING = 'PENDING',
  PROCESSING = 'PROCESSING',
  PUBLISHED = 'PUBLISHED',
  FAILED = 'FAILED',
}

export enum OutboxEventType {
  DISPATCH_CHUNKS = 'DISPATCH_CHUNKS',
}

export enum FailureType {
  TRANSIENT = 'TRANSIENT',
  PERMANENT = 'PERMANENT',
  UNKNOWN_OUTCOME = 'UNKNOWN_OUTCOME',
}

export interface DispatchChunksPayload {
  jobId: string;
}

export interface OutboxPayloadMap {
  [OutboxEventType.DISPATCH_CHUNKS]: DispatchChunksPayload;
}

export type CreateOutboxEvent = {
  [K in OutboxEventType]: {
    eventType: K;
    payload: OutboxPayloadMap[K];
    maxAttempts?: number;
  };
}[OutboxEventType];
