import { Injectable } from '@nestjs/common';
import { InjectQueue } from '@nestjs/bullmq';
import { InjectRepository } from '@nestjs/typeorm';
import { Queue } from 'bullmq';
import { Repository } from 'typeorm';

import { Chunk } from '../chunks/entities/chunk.entity';
import { OutboxEvent } from '../outbox/entities/outbox-event.entity';
import { OutboxEventHandler } from '../outbox/outbox-handler.decorator';
import { OutboxHandler } from '../outbox/outbox-handler.interface';
import { OutboxEventType } from '../outbox/outbox.types';

@Injectable()
@OutboxEventHandler(OutboxEventType.DISPATCH_CHUNKS)
export class DispatchChunksHandler implements OutboxHandler {
  constructor(
    @InjectRepository(Chunk) private readonly chunkRepo: Repository<Chunk>,
    @InjectQueue('analysis') private readonly queue: Queue,
  ) {}

  async execute(event: OutboxEvent, signal: AbortSignal): Promise<void> {
    const { jobId } = event.payload;
    if (typeof jobId !== 'string' || !jobId.trim()) {
      throw new Error('DISPATCH_CHUNKS requires a valid jobId');
    }

    signal.throwIfAborted();

    const chunks = await this.chunkRepo.find({
      where: { job: { id: jobId } },
      select: { id: true, maxAttempts: true },
    });

    if (chunks.length === 0) {
      throw new Error(`No chunks found for job ${jobId}`);
    }

    signal.throwIfAborted();

    await this.queue.addBulk(
      chunks.map((chunk) => ({
        name: 'analyze-chunk',
        data: { jobId, chunkId: chunk.id },
        opts: {
          jobId: `chunk-${chunk.id}`,
          attempts: chunk.maxAttempts,
          backoff: { type: 'exponential', delay: 1000 },
        },
      })),
    );
  }
}
