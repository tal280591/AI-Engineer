export type ChunkExecutionResult =
  | { outcome: 'COMPLETED' }
  | { outcome: 'SKIPPED' }
  | { outcome: 'DELAYED'; until: number }
  | { outcome: 'FAILED'; error: string; exhausted: boolean };
