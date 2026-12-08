export const CHUNK_LEASE_MS = 10 * 60 * 1000;

export type ChunkExecutionResult =
  | { outcome: 'COMPLETED' }
  | { outcome: 'SKIPPED' }
  | { outcome: 'FAILED'; error: string; exhausted: boolean };
