import { Injectable } from '@nestjs/common';

import { AiService } from '../ai/ai.service';
import { AIResponse } from '../ai/ai.interface';

import { ChunkExecutionResult } from './chunks.types';
import { ChunkExecutionService } from './chunk-execution.service';
@Injectable()
export class ChunksService {
  constructor(
    private readonly aiService: AiService,
    private readonly execution: ChunkExecutionService,
  ) {}

  /**
   * Processes one delivery and returns its execution outcome.
   *
   * Phase 2 mapping:
   * - Tools: aligns BullMQ attempts with one durable chunk unit.
   * - Memory: the chunk row still decides whether work is safe to run.
   * - State Machine: a failed result remains failed in Postgres before the
   *   error is rethrown to BullMQ.
   * - Guardrails: duplicate queue deliveries become no-ops for completed chunks.
   */
  async processQueuedChunk(chunkId: string): Promise<ChunkExecutionResult> {
    const chunk = await this.execution.claim(chunkId);
    if (!chunk) return this.resolveDelivery(chunkId);
    let response: AIResponse;
    const controller = new AbortController();
    let timer: ReturnType<typeof setTimeout> | undefined;
    try {
      response = await Promise.race([
        this.aiService.generate({ prompt: `Summarize this:\n${chunk.content}`, maxTokens: 500, signal: controller.signal }),
        new Promise<never>((_, reject) => {
          timer = setTimeout(() => {
            const error = new Error('LLM execution timed out');
            reject(error);
            controller.abort(error);
          }, 30000);
        }),
      ]);
    } catch (error) {
      await this.execution.fail(chunk, this.toErrorMessage(error), this.isRetryable(error));
      return this.resolveDelivery(chunkId);
    } finally {
      if (timer) clearTimeout(timer);
    }
    if (await this.execution.complete(chunkId, chunk.executionToken!, response)) return { outcome: 'COMPLETED' };
    return this.resolveDelivery(chunkId);
  }

  private async resolveDelivery(id: string): Promise<ChunkExecutionResult> {
    await this.execution.expireExhausted(id);
    const chunk = await this.execution.inspect(id);
    if (!chunk) throw new Error(`Chunk ${id} not found`);
    if (chunk.status === 'completed') return { outcome: 'COMPLETED' };
    if (chunk.status === 'failed') return { outcome: 'FAILED', error: chunk.lastError ?? 'Chunk failed', exhausted: true };
    const due = chunk.status === 'processing' ? chunk.leaseExpiresAt : chunk.nextAttemptAt;
    return { outcome: 'DELAYED', until: Math.max(Date.now() + 250, due?.getTime() ?? 0) };
  }

  private isRetryable(error: unknown): boolean {
    const status = (error as { status?: unknown } | null)?.status;
    return typeof status !== 'number' || status === 408 || status === 409 || status === 429 || status >= 500;
  }

  private toErrorMessage(error: unknown): string {
    if (error instanceof Error) {
      return error.message;
    }

    return String(error);
  }
}
