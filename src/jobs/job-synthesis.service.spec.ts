import { Repository } from 'typeorm';

import { AiService } from '../ai/ai.service';
import { Chunk } from '../chunks/entities/chunk.entity';
import { PlannerService } from '../workflows/planner.service';
import { Job } from './entities/job.entity';
import { JobSynthesisService } from './job-synthesis.service';

describe('JobSynthesisService', () => {
  let jobRepo: { findOne: jest.Mock; save: jest.Mock };
  let aiService: { generate: jest.Mock };
  let plannerService: {
    markStepRunning: jest.Mock;
    markStepDone: jest.Mock;
    markStepFailed: jest.Mock;
  };
  let service: JobSynthesisService;

  beforeEach(() => {
    jobRepo = {
      findOne: jest.fn(),
      save: jest.fn((job: Job) => job),
    };
    aiService = {
      generate: jest.fn(),
    };
    plannerService = {
      markStepRunning: jest.fn(),
      markStepDone: jest.fn(),
      markStepFailed: jest.fn(),
    };

    service = new JobSynthesisService(
      jobRepo as unknown as Repository<Job>,
      aiService as unknown as AiService,
      plannerService as unknown as PlannerService,
    );
  });

  it('creates one final summary from completed chunk summaries', async () => {
    const first = makeChunk({
      index: 0,
      summary: 'first chunk summary',
      inputTokens: 10,
      outputTokens: 3,
    });
    const second = makeChunk({
      index: 1,
      summary: 'second chunk summary',
      inputTokens: 12,
      outputTokens: 4,
    });
    const job = makeJob({ chunks: [second, first] });
    jobRepo.findOne.mockResolvedValue(job);
    aiService.generate.mockResolvedValue({
      content: 'overall summary',
      inputTokens: 9,
      outputTokens: 5,
    });

    const result = await service.processQueuedJobSynthesis(job.id);

    expect(aiService.generate).toHaveBeenCalledWith({
      // eslint-disable-next-line @typescript-eslint/no-unsafe-assignment
      prompt: expect.stringContaining('first chunk summary'),
      maxTokens: 500,
    });
    expect(result.status).toBe('completed');
    expect(result.finalSummary).toBe('overall summary');
    expect(result.finalSummaryInputTokens).toBe(9);
    expect(result.finalSummaryOutputTokens).toBe(5);
    expect(result.totalInputTokens).toBe(31);
    expect(result.totalOutputTokens).toBe(12);
    expect(result.synthesisAttempts).toBe(1);
    expect(result.completedAt).toBeInstanceOf(Date);
  });

  it('skips completed jobs without calling the provider again', async () => {
    const job = makeJob({ status: 'completed', finalSummary: 'done' });
    jobRepo.findOne.mockResolvedValue(job);

    const result = await service.processQueuedJobSynthesis(job.id);

    expect(result).toBe(job);
    expect(aiService.generate).not.toHaveBeenCalled();
    expect(jobRepo.save).not.toHaveBeenCalled();
  });

  it('throws retryable synthesis failures back to BullMQ', async () => {
    const job = makeJob({ synthesisAttempts: 0, synthesisMaxAttempts: 3 });
    jobRepo.findOne.mockResolvedValue(job);
    aiService.generate.mockRejectedValue(new Error('provider unavailable'));

    await expect(service.processQueuedJobSynthesis(job.id)).rejects.toThrow('provider unavailable');

    expect(job.status).toBe('synthesizing');
    expect(job.synthesisAttempts).toBe(1);
    expect(job.synthesisLastError).toBe('provider unavailable');
    expect(job.lastError).toContain('waiting for retry');
  });

  it('marks the job failed when synthesis attempts are exhausted', async () => {
    const job = makeJob({ synthesisAttempts: 2, synthesisMaxAttempts: 3 });
    jobRepo.findOne.mockResolvedValue(job);
    aiService.generate.mockRejectedValue(new Error('provider unavailable'));

    await expect(service.processQueuedJobSynthesis(job.id)).rejects.toThrow('provider unavailable');

    expect(job.status).toBe('failed');
    expect(job.synthesisAttempts).toBe(3);
    expect(job.synthesisLastError).toBe('provider unavailable');
    expect(job.lastError).toContain('Final synthesis failed');
    expect(job.failedAt).toBeInstanceOf(Date);
  });

  it('rejects synthesis when not all chunks are completed', async () => {
    const job = makeJob({
      chunks: [makeChunk({ status: 'completed' }), makeChunk({ status: 'failed' })],
    });
    jobRepo.findOne.mockResolvedValue(job);

    await expect(service.processQueuedJobSynthesis(job.id)).rejects.toThrow('not ready for final synthesis');

    expect(aiService.generate).not.toHaveBeenCalled();
  });
});

function makeJob(overrides: Partial<Job> = {}): Job {
  return {
    id: 'job-1',
    status: 'synthesizing',
    totalChunks: 2,
    completedChunks: 2,
    totalInputTokens: 0,
    totalOutputTokens: 0,
    finalSummary: null,
    finalSummaryInputTokens: 0,
    finalSummaryOutputTokens: 0,
    synthesisAttempts: 0,
    synthesisMaxAttempts: 3,
    synthesisLastError: null,
    synthesisStartedAt: null,
    synthesisCompletedAt: null,
    synthesisFailedAt: null,
    lastError: null,
    startedAt: null,
    completedAt: null,
    failedAt: null,
    chunks: [makeChunk({ index: 0 }), makeChunk({ index: 1 })],
    ...overrides,
  } as Job;
}

function makeChunk(overrides: Partial<Chunk> = {}): Chunk {
  return {
    id: 'chunk-1',
    index: 0,
    content: 'chunk content',
    status: 'completed',
    summary: 'chunk summary',
    attempts: 1,
    maxAttempts: 3,
    lastError: null,
    startedAt: new Date(),
    completedAt: new Date(),
    failedAt: null,
    inputTokens: 10,
    outputTokens: 3,
    job: {} as Job,
    ...overrides,
  } as Chunk;
}
