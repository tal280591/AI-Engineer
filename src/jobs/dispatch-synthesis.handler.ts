import { Injectable } from '@nestjs/common';
import { InjectQueue } from '@nestjs/bullmq';
import { InjectRepository } from '@nestjs/typeorm';
import { Queue } from 'bullmq';
import { Repository } from 'typeorm';
import { Job } from './entities/job.entity';
import { OutboxEvent } from '../outbox/entities/outbox-event.entity';
import { OutboxEventHandler } from '../outbox/outbox-handler.decorator';
import { OutboxHandler } from '../outbox/outbox-handler.interface';
import { OutboxEventType } from '../outbox/outbox.types';
import { JOB_SYNTHESIS_QUEUE_NAME, JOB_SYNTHESIS_JOB_NAME } from './job-synthesis.constants';

@Injectable()
@OutboxEventHandler(OutboxEventType.DISPATCH_SYNTHESIS)
export class DispatchSynthesisHandler implements OutboxHandler {
  constructor(
    @InjectRepository(Job) private readonly jobs: Repository<Job>,
    @InjectQueue(JOB_SYNTHESIS_QUEUE_NAME) private readonly queue: Queue,
  ) {}
  async execute(event: OutboxEvent, signal: AbortSignal): Promise<void> {
    const { jobId } = event.payload;
    if (typeof jobId !== 'string' || !jobId.trim()) throw new Error('Missing jobId');
    signal.throwIfAborted();
    const job = await this.jobs.findOneByOrFail({ id: jobId });
    if (job.status !== 'synthesis_pending' && job.status !== 'synthesizing') return;
    signal.throwIfAborted();
    await this.queue.add(
      JOB_SYNTHESIS_JOB_NAME,
      { jobId },
      { jobId: `synthesis-${jobId}`, attempts: 5, backoff: { type: 'exponential', delay: 1000 } },
    );
  }
}
