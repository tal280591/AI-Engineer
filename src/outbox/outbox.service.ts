import { Injectable } from '@nestjs/common';
import { Brackets, DataSource, EntityManager } from 'typeorm';
import { OutboxEvent } from './entities/outbox-event.entity';
import { CreateOutboxEvent, FailureType, OutboxEventType, OutboxStatus } from './outbox.types';

@Injectable()
export class OutboxService {
  constructor(private readonly dataSource: DataSource) {}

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
  /**
   * Acquire a batch in a short transaction. Broker calls happen after commit.
   * An attempt counts a committed claim, not an external invocation.
   */
  async claimEvents(
    dispatcherId: string,
    batchSize: number,
    leaseDurationMs: number,
  ): Promise<OutboxEvent[]> {
    if (typeof dispatcherId !== 'string' || !dispatcherId.trim()) {
      throw new Error('dispatcherId is required');
    }
    for (const value of [batchSize, leaseDurationMs]) {
      if (!Number.isSafeInteger(value) || value < 1 || value > 2147483647) {
        throw new Error('batchSize and leaseDurationMs must be positive integers');
      }
    }

    return this.dataSource.transaction(async (manager) => {
      await this.failExhaustedEvents(manager, batchSize);
      const events = await this.findEligibleEvents(manager, batchSize);
      if (!events.length) return [];

      // Use the database clock rather than potentially skewed dispatcher clocks.
      const [{ now }] = await manager.query('SELECT clock_timestamp() AS now');
      const claimedAt = new Date(now);
      const leaseExpiresAt = new Date(claimedAt.getTime() + leaseDurationMs);

      for (const event of events) {
        if (event.status === OutboxStatus.PROCESSING) {
          event.failureType = FailureType.UNKNOWN_OUTCOME;
          event.lastError = 'Previous ownership lease expired';
        }
        event.status = OutboxStatus.PROCESSING;
        event.claimedBy = dispatcherId;
        event.claimedAt = claimedAt;
        event.leaseExpiresAt = leaseExpiresAt;
        event.nextAttemptAt = null;
        event.claimVersion += 1;
        event.attempts += 1;
      }

      return manager.save(OutboxEvent, events);
    });
  }

  private async findEligibleEvents(
    manager: EntityManager,
    batchSize: number,
  ): Promise<OutboxEvent[]> {
    return manager
      .getRepository(OutboxEvent)
      .createQueryBuilder('event')
      .where('event.attempts < event.maxAttempts')
      .andWhere(
        new Brackets((qb) => {
          qb.where(
            'event.status = :pending AND (event.nextAttemptAt IS NULL OR event.nextAttemptAt <= statement_timestamp())',
            { pending: OutboxStatus.PENDING },
          ).orWhere(
            'event.status = :processing AND event.leaseExpiresAt <= statement_timestamp()',
            { processing: OutboxStatus.PROCESSING },
          );
        }),
      )
      .orderBy('event.createdAt', 'ASC')
      .addOrderBy('event.id', 'ASC')
      .take(batchSize)
      .setLock('pessimistic_write')
      .setOnLocked('skip_locked')
      .getMany();
  }

  private async failExhaustedEvents(
    manager: EntityManager,
    batchSize: number,
  ): Promise<void> {
    // Bound cleanup work and skip rows owned by another claim transaction.
    const events = await manager
      .getRepository(OutboxEvent)
      .createQueryBuilder('event')
      .where('event.status = :processing', {
        processing: OutboxStatus.PROCESSING,
      })
      .andWhere('event.leaseExpiresAt <= statement_timestamp()')
      .andWhere('event.attempts >= event.maxAttempts')
      .orderBy('event.leaseExpiresAt', 'ASC')
      .addOrderBy('event.id', 'ASC')
      .take(batchSize)
      .setLock('pessimistic_write')
      .setOnLocked('skip_locked')
      .getMany();

    for (const event of events) {
      event.status = OutboxStatus.FAILED;
      event.failureType = FailureType.UNKNOWN_OUTCOME;
      event.lastError = 'Final ownership lease expired; publication outcome unknown';
      event.claimedBy = null;
      event.claimedAt = null;
      event.leaseExpiresAt = null;
      event.nextAttemptAt = null;
    }

    if (events.length) await manager.save(OutboxEvent, events);
  }
}
