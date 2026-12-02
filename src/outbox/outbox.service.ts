import { Injectable } from '@nestjs/common';
import { EntityManager } from 'typeorm';
import { OutboxEvent } from './entities/outbox-event.entity';
import { CreateOutboxEvent, OutboxEventType, OutboxStatus } from './outbox.types';

@Injectable()
export class OutboxService {
  /**
   * The caller owns the transaction boundary. Never publish to the broker here.
   */
  async createEvent(
    manager: EntityManager,
    input: CreateOutboxEvent,
  ): Promise<OutboxEvent> {
    if (!manager.queryRunner?.isTransactionActive) {
      throw new Error('Outbox creation requires an active caller transaction');
    }

    if (input.eventType !== OutboxEventType.DISPATCH_CHUNKS) {
      throw new Error('Unsupported outbox event type');
    }

    if (typeof input.payload?.jobId !== 'string' || !input.payload.jobId.trim()) {
      throw new Error('DISPATCH_CHUNKS requires a jobId');
    }

    const maxAttempts = input.maxAttempts ?? 3;
    if (!Number.isSafeInteger(maxAttempts) || maxAttempts < 1 || maxAttempts > 2147483647) {
      throw new Error('maxAttempts must be a positive PostgreSQL integer');
    }

    const event = manager.create(OutboxEvent, {
      eventType: input.eventType,
      payload: { ...input.payload },
      status: OutboxStatus.PENDING,
      maxAttempts,
      nextAttemptAt: null,
    });

    return manager.save(OutboxEvent, event);
  }
}
