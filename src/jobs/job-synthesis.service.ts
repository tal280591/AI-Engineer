import { Injectable } from '@nestjs/common';
import { InjectRepository } from '@nestjs/typeorm';
import { Repository } from 'typeorm';

import { AiService } from '../ai/ai.service';
import { AIResponse } from '../ai/ai.interface';
import { Chunk } from '../chunks/entities/chunk.entity';
import { Job } from './entities/job.entity';

const SYNTHESIS_MAX_TOKENS = 500;

/**
 * Executes final job summary synthesis after all chunks are completed.
 *
 * Phase 2 mapping:
 * - Workflow: performs the reduce step from chunk summaries to one job summary.
 * - Tools: calls the configured AI provider for final synthesis only.
 * - Memory: reads completed chunk summaries and persists synthesis attempts.
 * - State Machine: synthesizing -> completed or failed.
 * - Guardrails: retries final synthesis without reprocessing completed chunks.
 */
@Injectable()
export class JobSynthesisService {
  constructor(
    @InjectRepository(Job) private readonly jobRepo: Repository<Job>,
    private readonly aiService: AiService,
  ) {}

  /**
   * Processes one queued final-synthesis task.
   *
   * Phase 2 mapping:
   * - Orchestrator: handles job-level synthesis as its own retryable unit.
   * - Memory: completed chunk summaries are the input; finalSummary is output.
   * - Guardrails: completed jobs are no-ops, and exhausted synthesis attempts
   *   are not retried by the service.
   */
  async processQueuedJobSynthesis(jobId: string): Promise<Job> {
    const job = await this.jobRepo.findOne({
      where: { id: jobId },
      relations: ['chunks'],
    });

    if (!job) {
      throw new Error(`Job ${jobId} not found`);
    }

    if (job.status === 'completed' && job.finalSummary) {
      return job;
    }

    const chunks = this.sortChunks(job.chunks);
    if (!this.areAllChunksCompleted(chunks)) {
      throw new Error(`Job ${job.id} is not ready for final synthesis`);
    }

    if (job.synthesisAttempts >= job.synthesisMaxAttempts) {
      this.applySynthesisFailedState(
        job,
        'Final synthesis retry attempts exhausted',
      );
      return this.jobRepo.save(job);
    }

    await this.markSynthesisRunning(job);

    try {
      const response = await this.aiService.generate({
        prompt: this.buildFinalSummaryPrompt(chunks),
        maxTokens: SYNTHESIS_MAX_TOKENS,
      });

      this.applySynthesisCompletedState(job, chunks, response);
      return this.jobRepo.save(job);
    } catch (error) {
      const message = this.toErrorMessage(error);
      if (job.synthesisAttempts >= job.synthesisMaxAttempts) {
        this.applySynthesisFailedState(job, message);
      } else {
        this.applyRetryableSynthesisFailureState(job, message);
      }

      await this.jobRepo.save(job);
      throw error;
    }
  }

  private async markSynthesisRunning(job: Job): Promise<void> {
    job.status = 'synthesizing';
    job.synthesisAttempts += 1;
    job.synthesisStartedAt = new Date();
    job.synthesisFailedAt = null;
    job.synthesisLastError = null;
    job.completedAt = null;
    job.failedAt = null;
    job.lastError = null;
    await this.jobRepo.save(job);
  }

  private applySynthesisCompletedState(
    job: Job,
    chunks: Chunk[],
    response: AIResponse,
  ): void {
    const completedChunks = chunks.filter((chunk) => chunk.status === 'completed');
    const chunkInputTokens = completedChunks.reduce(
      (total, chunk) => total + chunk.inputTokens,
      0,
    );
    const chunkOutputTokens = completedChunks.reduce(
      (total, chunk) => total + chunk.outputTokens,
      0,
    );

    job.status = 'completed';
    job.finalSummary = response.content;
    job.finalSummaryInputTokens = response.inputTokens;
    job.finalSummaryOutputTokens = response.outputTokens;
    job.totalInputTokens = chunkInputTokens + response.inputTokens;
    job.totalOutputTokens = chunkOutputTokens + response.outputTokens;
    job.completedAt = new Date();
    job.failedAt = null;
    job.lastError = null;
    job.synthesisCompletedAt = new Date();
    job.synthesisFailedAt = null;
    job.synthesisLastError = null;
  }

  private applyRetryableSynthesisFailureState(job: Job, message: string): void {
    job.status = 'synthesizing';
    job.synthesisLastError = message;
    job.synthesisFailedAt = new Date();
    job.lastError = `Final synthesis failed; waiting for retry: ${message}`;
  }

  private applySynthesisFailedState(job: Job, message: string): void {
    job.status = 'failed';
    job.finalSummary = null;
    job.finalSummaryInputTokens = 0;
    job.finalSummaryOutputTokens = 0;
    job.completedAt = null;
    job.failedAt = new Date();
    job.lastError = `Final synthesis failed: ${message}`;
    job.synthesisLastError = message;
    job.synthesisFailedAt = new Date();
  }

  private buildFinalSummaryPrompt(chunks: Chunk[]): string {
    const chunkSummaries = chunks
      .map((chunk) => `Chunk ${chunk.index + 1}:\n${chunk.summary ?? ''}`)
      .join('\n\n');

    return [
      'Create one coherent overall summary of the original document.',
      'Use the chunk summaries as intermediate notes, not as text to concatenate.',
      'Return only the final summary.',
      '',
      chunkSummaries,
    ].join('\n');
  }

  private areAllChunksCompleted(chunks: Chunk[]): boolean {
    return chunks.length > 0 && chunks.every((chunk) => chunk.status === 'completed');
  }

  private sortChunks(chunks: Chunk[]): Chunk[] {
    return [...chunks].sort((a, b) => a.index - b.index);
  }

  private toErrorMessage(error: unknown): string {
    if (error instanceof Error) {
      return error.message;
    }

    return String(error);
  }
}
