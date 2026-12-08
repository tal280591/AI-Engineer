import { Queue } from 'bullmq';
import { Repository } from 'typeorm';
import { AiService } from '../ai/ai.service';
import { Job } from '../jobs/entities/job.entity';
import { JOB_SYNTHESIS_JOB_NAME } from '../jobs/job-synthesis.constants';
import { PlannerService } from '../workflows/planner.service';
import { ChunksService } from './chunks.service';
import { ChunkExecutionService } from './chunk-execution.service';
import { Chunk } from './entities/chunk.entity';

describe('ChunksService', () => {
  const jobRepo = { findOne: jest.fn(), save: jest.fn() };
  const chunkRepo = { findOne: jest.fn() };
  const jobSynthesisQueue = { add: jest.fn() };
  const aiService = { generate: jest.fn() };
  const plannerService = { markStepRunning: jest.fn(), markStepDone: jest.fn(), markStepFailed: jest.fn() };
  const execution = { claim: jest.fn(), inspect: jest.fn(), complete: jest.fn(), fail: jest.fn(), expireExhausted: jest.fn() };
  let service: ChunksService;
  beforeEach(() => {
    jest.resetAllMocks();
    service = new ChunksService(
      jobRepo as unknown as Repository<Job>,
      chunkRepo as unknown as Repository<Chunk>,
      jobSynthesisQueue as unknown as Queue,
      aiService as unknown as AiService,
      execution as unknown as ChunkExecutionService,
      plannerService as unknown as PlannerService,
    );
  });
  it('acknowledges completed chunks without invoking AI', async () => {
    execution.claim.mockResolvedValue(null);
    execution.inspect.mockResolvedValue(makeChunk({ status: 'completed' }));
    expect(await service.processQueuedChunk('chunk-1')).toEqual({ outcome: 'COMPLETED' });
    expect(aiService.generate).not.toHaveBeenCalled();
  });
  it('delays duplicate delivery until lease expiry', async () => {
    const due = new Date(Date.now() + 60000);
    execution.claim.mockResolvedValue(null);
    execution.inspect.mockResolvedValue(makeChunk({ status: 'processing', leaseExpiresAt: due }));
    expect(await service.processQueuedChunk('chunk-1')).toEqual({ outcome: 'DELAYED', until: due.getTime() });
    expect(aiService.generate).not.toHaveBeenCalled();
  });
  it('persists successful response using the execution token', async () => {
    const chunk = makeChunk({ status: 'processing', executionToken: 'token' });
    const response = { content: 'summary', inputTokens: 10, outputTokens: 4 };
    execution.claim.mockResolvedValue(chunk);
    aiService.generate.mockResolvedValue(response);
    execution.complete.mockResolvedValue(true);
    expect(await service.processQueuedChunk(chunk.id)).toEqual({ outcome: 'COMPLETED' });
    expect(execution.complete).toHaveBeenCalledWith(chunk.id, 'token', response);
  });
  it('delays retryable failures according to persisted retry time', async () => {
    const chunk = makeChunk({ status: 'processing', executionToken: 'token', attempts: 1 });
    const due = new Date(Date.now() + 10000);
    execution.claim.mockResolvedValue(chunk);
    aiService.generate.mockRejectedValue(new Error('unavailable'));
    execution.inspect.mockResolvedValue(makeChunk({ nextAttemptAt: due }));
    expect(await service.processQueuedChunk(chunk.id)).toEqual({ outcome: 'DELAYED', until: due.getTime() });
    expect(execution.fail).toHaveBeenCalledWith(chunk, 'unavailable', true);
  });
  it('does not acknowledge a stale completion while another worker owns the chunk', async () => {
    execution.claim.mockResolvedValue(makeChunk({ executionToken: 'old' }));
    aiService.generate.mockResolvedValue({ content: 'stale', inputTokens: 1, outputTokens: 1 });
    execution.complete.mockResolvedValue(false);
    execution.inspect.mockResolvedValue(makeChunk({ status: 'processing', leaseExpiresAt: new Date(Date.now() + 60000) }));
    expect((await service.processQueuedChunk('chunk-1')).outcome).toBe('DELAYED');
  });
  it('queues final synthesis for the parent job after a chunk event completes all chunks', async () => {
    const job = makeJob({ id: 'job-for-chunk' });
    const chunk = makeChunk({ id: 'chunk-for-event', job });
    const completed = makeChunk({
      index: 0,
      status: 'completed',
      summary: 'done',
      inputTokens: 8,
      outputTokens: 2,
    });
    const jobWithChunks = makeJob({ id: job.id, chunks: [completed] });
    chunkRepo.findOne.mockResolvedValue(chunk);
    jobRepo.findOne.mockResolvedValue(jobWithChunks);

    const result = await service.finalizeJobForChunk(chunk.id);

    expect(result.job.status).toBe('synthesizing');
    expect(result.job.totalInputTokens).toBe(8);
    expect(result.job.totalOutputTokens).toBe(2);
    expect(jobSynthesisQueue.add).toHaveBeenCalledWith(
      JOB_SYNTHESIS_JOB_NAME,
      { jobId: job.id },
      expect.objectContaining({
        jobId: `synthesis-${job.id}`,
        attempts: 3,
      }),
    );
  });

  it('finalizes a job from chunk state without double-counting tokens', async () => {
    const completed = makeChunk({
      index: 0,
      status: 'completed',
      summary: 'summary one',
      inputTokens: 10,
      outputTokens: 3,
    });
    const retryableFailed = makeChunk({
      index: 1,
      status: 'pending',
      attempts: 1,
      maxAttempts: 3,
    });
    const job = makeJob({ chunks: [retryableFailed, completed] });
    jobRepo.findOne.mockResolvedValue(job);

    const result = await service.finalizeJobStatus(job.id);

    expect(result.hasRetryableFailures).toBe(true);
    expect(job.status).toBe('running');
    expect(job.completedChunks).toBe(1);
    expect(job.totalInputTokens).toBe(10);
    expect(job.totalOutputTokens).toBe(3);
    expect(job.finalSummary).toBeNull();
    expect(job.lastError).toContain('retryable failed chunks');
    expect(jobSynthesisQueue.add).not.toHaveBeenCalled();
  });

  it('queues synthesis instead of completing the job when every chunk completed', async () => {
    const first = makeChunk({
      index: 0,
      status: 'completed',
      summary: 'first',
      inputTokens: 5,
      outputTokens: 2,
    });
    const second = makeChunk({
      index: 1,
      status: 'completed',
      summary: 'second',
      inputTokens: 7,
      outputTokens: 3,
    });
    const job = makeJob({ chunks: [second, first] });
    jobRepo.findOne.mockResolvedValue(job);

    const result = await service.finalizeJobStatus(job.id);

    expect(result.hasRetryableFailures).toBe(false);
    expect(job.status).toBe('synthesizing');
    expect(job.completedChunks).toBe(2);
    expect(job.totalInputTokens).toBe(12);
    expect(job.totalOutputTokens).toBe(5);
    expect(job.finalSummary).toBeNull();
    expect(job.completedAt).toBeNull();
    expect(jobSynthesisQueue.add).toHaveBeenCalledWith(
      JOB_SYNTHESIS_JOB_NAME,
      { jobId: job.id },
      expect.objectContaining({
        jobId: `synthesis-${job.id}`,
        attempts: 3,
      }),
    );
  });

  it('marks the job failed when a chunk exhausts retry attempts', async () => {
    const exhausted = makeChunk({
      status: 'failed',
      attempts: 3,
      maxAttempts: 3,
      lastError: 'still failing',
    });
    const job = makeJob({ chunks: [exhausted] });
    jobRepo.findOne.mockResolvedValue(job);

    const result = await service.finalizeJobStatus(job.id);

    expect(result.hasRetryableFailures).toBe(false);
    expect(job.status).toBe('failed');
    expect(job.lastError).toContain('exhausted retry attempts');
    expect(job.failedAt).toBeInstanceOf(Date);
    expect(jobSynthesisQueue.add).not.toHaveBeenCalled();
  });
});

function makeJob(overrides: Partial<Job> = {}): Job {
  return {
    id: 'job-1',
    status: 'pending',
    totalChunks: 0,
    completedChunks: 0,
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
    chunks: [],
    ...overrides,
  } as Job;
}

function makeChunk(overrides: Partial<Chunk> = {}): Chunk {
  return {
    id: 'chunk-1',
    index: 0,
    content: 'chunk content',
    status: 'pending',
    summary: null,
    attempts: 0,
    executionToken: null,
    leaseExpiresAt: null,
    nextAttemptAt: new Date(),
    maxAttempts: 3,
    lastError: null,
    startedAt: null,
    completedAt: null,
    failedAt: null,
    inputTokens: 0,
    outputTokens: 0,
    job: makeJob(),
    ...overrides,
  } as Chunk;
}
