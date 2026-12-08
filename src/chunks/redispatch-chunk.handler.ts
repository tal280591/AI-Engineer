import { InjectQueue } from '@nestjs/bullmq';
import { Injectable } from '@nestjs/common';
import { InjectRepository } from '@nestjs/typeorm';
import { Queue } from 'bullmq';
import { Repository } from 'typeorm';
import { OutboxEvent } from '../outbox/entities/outbox-event.entity';
import { OutboxEventHandler } from '../outbox/outbox-handler.decorator';
import { OutboxHandler } from '../outbox/outbox-handler.interface';
import { OutboxEventType } from '../outbox/outbox.types';
import { Chunk } from './entities/chunk.entity';

@Injectable()
@OutboxEventHandler(OutboxEventType.REDISPATCH_CHUNK)
export class RedispatchChunkHandler implements OutboxHandler {
  constructor(
    @InjectRepository(Chunk) private readonly chunks: Repository<Chunk>,
    @InjectQueue('analysis') private readonly queue: Queue,
  ) {}

  async execute(event: OutboxEvent, signal: AbortSignal): Promise<void> {
    const { jobId, chunkId } = event.payload;
    if (typeof jobId !== 'string' || typeof chunkId !== 'string' || !jobId.trim() || !chunkId.trim()) {
      throw new Error('Invalid redispatch payload');
    }
    signal.throwIfAborted();
    const chunk = await this.chunks.findOneBy({ id: chunkId, job: { id: jobId } });
    if (!chunk) throw new Error('Redispatch chunk not found');
    if (chunk.status === 'completed' || chunk.status === 'running' || chunk.attempts >= chunk.maxAttempts) return;
    signal.throwIfAborted();
    await this.queue.add('analyze-chunk', { jobId, chunkId }, {
      jobId: `redispatch-${event.id}`,
      attempts: chunk.maxAttempts - chunk.attempts,
      backoff: { type: 'exponential', delay: 1000 },
    });
  }
}
