import { AiService } from '../ai/ai.service';
import { Job } from './entities/job.entity';
import { JobSynthesisExecutionService } from './job-synthesis-execution.service';
import { JobSynthesisService } from './job-synthesis.service';

describe('JobSynthesisService', () => {
  const ai = { generate: jest.fn() };
  const execution = {
    claim: jest.fn(),
    loadChunks: jest.fn(),
    complete: jest.fn(),
    fail: jest.fn(),
    inspect: jest.fn(),
    expireExhausted: jest.fn(),
  };
  const service = new JobSynthesisService(ai as unknown as AiService, execution as unknown as JobSynthesisExecutionService);
  const job = Object.assign(new Job(), { id: 'job', totalChunks: 2, synthesisExecutionToken: 'token' });
  const response = { content: 'summary', inputTokens: 9, outputTokens: 5 };
  beforeEach(() => {
    jest.resetAllMocks();
    execution.claim.mockResolvedValue(job);
    execution.loadChunks.mockResolvedValue({
      chunks: [
        { index: 1, status: 'completed', summary: 'second' },
        { index: 0, status: 'completed', summary: 'first' },
      ],
    });
    ai.generate.mockResolvedValue(response);
    execution.complete.mockResolvedValue(true);
  });
  it('combines ordered summaries and persists under the claim', async () => {
    expect(await service.processQueuedJobSynthesis(job.id)).toEqual({ outcome: 'COMPLETED' });
    expect(ai.generate).toHaveBeenCalledWith(
      expect.objectContaining({ prompt: expect.stringMatching(/first[\s\S]*second/), maxTokens: 500, signal: expect.any(AbortSignal) }),
    );
    expect(execution.complete).toHaveBeenCalledWith(job, response);
  });
  it('acknowledges completed redelivery without AI', async () => {
    execution.claim.mockResolvedValue(null);
    execution.inspect.mockResolvedValue({ status: 'completed' });
    expect(await service.processQueuedJobSynthesis(job.id)).toEqual({ outcome: 'COMPLETED' });
    expect(ai.generate).not.toHaveBeenCalled();
  });
  it('delays active ownership', async () => {
    const due = new Date(Date.now() + 60000);
    execution.claim.mockResolvedValue(null);
    execution.inspect.mockResolvedValue({ status: 'synthesizing', synthesisLeaseExpiresAt: due });
    expect(await service.processQueuedJobSynthesis(job.id)).toEqual({ outcome: 'DELAYED', until: due.getTime() });
    expect(ai.generate).not.toHaveBeenCalled();
  });
  it('uses persisted retry eligibility', async () => {
    const due = new Date(Date.now() + 10000);
    ai.generate.mockRejectedValue(new Error('unavailable'));
    execution.inspect.mockResolvedValue({ status: 'synthesis_pending', synthesisNextAttemptAt: due });
    expect(await service.processQueuedJobSynthesis(job.id)).toEqual({ outcome: 'DELAYED', until: due.getTime() });
    expect(execution.fail).toHaveBeenCalledWith(job, 'unavailable', true);
  });
  it('rejects invalid input without AI', async () => {
    execution.loadChunks.mockResolvedValue({ chunks: [] });
    execution.inspect.mockResolvedValue({ status: 'failed' });
    expect((await service.processQueuedJobSynthesis(job.id)).outcome).toBe('FAILED');
    expect(execution.fail).toHaveBeenCalledWith(job, 'Invalid synthesis input state', false);
    expect(ai.generate).not.toHaveBeenCalled();
  });
  it('does not acknowledge stale completion', async () => {
    execution.complete.mockResolvedValue(false);
    execution.inspect.mockResolvedValue({ status: 'synthesizing', synthesisLeaseExpiresAt: new Date(Date.now() + 60000) });
    expect((await service.processQueuedJobSynthesis(job.id)).outcome).toBe('DELAYED');
  });
  it('classifies permanent provider failure', async () => {
    ai.generate.mockRejectedValue(Object.assign(new Error('bad request'), { status: 400 }));
    execution.inspect.mockResolvedValue({ status: 'failed', lastError: 'bad request' });
    expect(await service.processQueuedJobSynthesis(job.id)).toEqual({ outcome: 'FAILED', error: 'bad request' });
    expect(execution.fail).toHaveBeenCalledWith(job, 'bad request', false);
  });
});
