export type ChunkExecutionResult =
  | { outcome: 'COMPLETED' }
  | { outcome: 'SKIPPED' }
  | { outcome: 'FAILED'; error: string; exhausted: boolean };
