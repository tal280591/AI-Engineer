import { Injectable } from '@nestjs/common';
import { AiService } from '../ai/ai.service';
import { AIResponse } from '../ai/ai.interface';
import { Chunk } from '../chunks/entities/chunk.entity';
import { JobSynthesisExecutionService } from './job-synthesis-execution.service';

export type SynthesisResult =
  | { outcome: 'COMPLETED' | 'SKIPPED' }
  | { outcome: 'DELAYED'; until: number }
  | { outcome: 'FAILED'; error: string };

@Injectable()
export class JobSynthesisService {
  constructor(
    private readonly aiService: AiService,
    private readonly execution: JobSynthesisExecutionService,
  ) {}

  async processQueuedJobSynthesis(id: string): Promise<SynthesisResult> {
    const job = await this.execution.claim(id);
    if (!job) return this.resolveDelivery(id);
    const loaded = await this.execution.loadChunks(id);
    const chunks = [...loaded.chunks].sort((a, b) => a.index - b.index);
    if (!job.totalChunks || chunks.length !== job.totalChunks || chunks.some((c) => c.status !== 'completed')) {
      await this.execution.fail(job, 'Invalid synthesis input state', false);
      return this.resolveDelivery(id);
    }
    const controller = new AbortController();
    let timer: ReturnType<typeof setTimeout> | undefined;
    let response: AIResponse;
    try {
      response = await Promise.race([
        this.aiService.generate({ prompt: this.buildFinalSummaryPrompt(chunks), maxTokens: 500, signal: controller.signal }),
        new Promise<never>((_, reject) => {
          timer = setTimeout(() => {
            const error = new Error('Synthesis timed out');
            reject(error);
            controller.abort(error);
          }, 30000);
        }),
      ]);
    } catch (error) {
      const status = (error as { status?: unknown } | null)?.status;
      const retryable = typeof status !== 'number' || [408, 409, 429].includes(status) || status >= 500;
      await this.execution.fail(job, error instanceof Error ? error.message : String(error), retryable);
      return this.resolveDelivery(id);
    } finally {
      if (timer) clearTimeout(timer);
    }
    if (await this.execution.complete(job, response)) return { outcome: 'COMPLETED' };
    return this.resolveDelivery(id);
  }

  private async resolveDelivery(id: string): Promise<SynthesisResult> {
    await this.execution.expireExhausted(id);
    const job = await this.execution.inspect(id);
    if (!job) throw new Error(`Job ${id} not found`);
    if (job.status === 'completed') return { outcome: 'COMPLETED' };
    if (job.status === 'failed') return { outcome: 'FAILED', error: job.lastError ?? 'Job failed' };
    if (job.status !== 'synthesizing' && job.status !== 'synthesis_pending') return { outcome: 'SKIPPED' };
    const due = job.status === 'synthesizing' ? job.synthesisLeaseExpiresAt : job.synthesisNextAttemptAt;
    return { outcome: 'DELAYED', until: Math.max(Date.now() + 250, due?.getTime() ?? 0) };
  }

  private buildFinalSummaryPrompt(chunks: Chunk[]): string {
    const chunkSummaries = chunks.map((chunk) => `Chunk ${chunk.index + 1}:\n${chunk.summary ?? ''}`).join('\n\n');

    return [
      'Create one coherent overall summary of the original document.',
      'Use the chunk summaries as intermediate notes, not as text to concatenate.',
      'Return only the final summary.',
      '',
      chunkSummaries,
    ].join('\n');
  }
}
