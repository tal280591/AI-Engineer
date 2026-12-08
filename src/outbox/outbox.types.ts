export enum OutboxStatus {
  PENDING = 'PENDING',
  PROCESSING = 'PROCESSING',
  PUBLISHED = 'PUBLISHED',
  FAILED = 'FAILED',
}

export enum OutboxEventType {
  DISPATCH_CHUNKS = 'DISPATCH_CHUNKS',
  CHUNK_TERMINATED = 'CHUNK_TERMINATED',
  DISPATCH_SYNTHESIS = 'DISPATCH_SYNTHESIS',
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
  [OutboxEventType.CHUNK_TERMINATED]: { jobId: string; chunkId: string };
  [OutboxEventType.DISPATCH_SYNTHESIS]: { jobId: string };
}

export type CreateOutboxEvent = {
  [K in OutboxEventType]: {
    eventType: K;
    payload: OutboxPayloadMap[K];
    maxAttempts?: number;
  };
}[OutboxEventType];

export interface OutboxOwnership {
  eventId: string;
  dispatcherId: string;
  claimVersion: number;
}

export interface OutboxFailure {
  failureType: FailureType;
  lastError: string;
}

export type OutboxTransitionResult = { outcome: 'APPLIED' } | { outcome: 'REJECTED' };
