import { Injectable } from '@nestjs/common';
import { Brackets, DataSource, EntityManager, UpdateResult } from 'typeorm';
import { OutboxEvent } from './entities/outbox-event.entity';
import {
  CreateOutboxEvent,
  FailureType,
  OutboxEventType,
  OutboxFailure,
  OutboxOwnership,
  OutboxStatus,
  OutboxTransitionResult,
} from './outbox.types';

@Injectable()
export class OutboxService {
  constructor(private readonly dataSource: DataSource) {}

  /**
   * The caller owns the transaction boundary. Never publish to the broker here.
   */
  async createEvent(manager: EntityManager, input: CreateOutboxEvent): Promise<OutboxEvent> {
    if (!manager.queryRunner?.isTransactionActive) {
      throw new Error('Outbox creation requires an active caller transaction');
    }

    if (!Object.values(OutboxEventType).includes(input.eventType)) {
      throw new Error('Unsupported outbox event type');
    }

    if (typeof input.payload?.jobId !== 'string' || !input.payload.jobId.trim()) {
      throw new Error('Outbox event requires a jobId');
    }

    if (input.eventType === OutboxEventType.REDISPATCH_CHUNK && (typeof input.payload.chunkId !== 'string' || !input.payload.chunkId.trim())) {
      throw new Error('REDISPATCH_CHUNK requires a chunkId');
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
  async claimEvents(dispatcherId: string, batchSize: number, leaseDurationMs: number, eventType: OutboxEventType): Promise<OutboxEvent[]> {
    if (typeof dispatcherId !== 'string' || !dispatcherId.trim()) {
      throw new Error('dispatcherId is required');
    }
    for (const value of [batchSize, leaseDurationMs]) {
      if (!Number.isSafeInteger(value) || value < 1 || value > 2147483647) {
        throw new Error('batchSize and leaseDurationMs must be positive integers');
      }
    }

    if (!Object.values(OutboxEventType).includes(eventType)) {
      throw new Error('eventType must be a supported outbox event type');
    }

    return this.dataSource.transaction(async (manager) => {
      await this.failExhaustedEvents(manager, batchSize, eventType);
      const events = await this.findEligibleEvents(manager, batchSize, eventType);
      if (!events.length) return [];

      // Use the database clock rather than potentially skewed dispatcher clocks.
      const [{ now }]: { now: Date }[] = await manager.query('SELECT clock_timestamp() AS now');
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

  /**
   * Record a confirmed broker acknowledgement under the current claim.
   * Database exceptions propagate; a rejected transition is not a DB failure.
   */
  async markPublished(ownership: OutboxOwnership): Promise<OutboxTransitionResult> {
    const result = await this.ownedEventUpdate(ownership)
      .set({
        status: OutboxStatus.PUBLISHED,
        // publishedAt: () => 'clock_timestamp()',
        claimedBy: null,
        claimedAt: null,
        leaseExpiresAt: null,
        nextAttemptAt: null,
        failureType: null,
        lastError: null,
      })
      .execute();

    return this.transitionResult(result);
  }

  /**
   * Persist a publication failure and determine retry eligibility using
   * the current database counters, not a snapshot from the claim.
   */
  async markFailed(ownership: OutboxOwnership, failure: OutboxFailure): Promise<OutboxTransitionResult> {
    if (!Object.values(FailureType).includes(failure.failureType)) {
      throw new Error('Unsupported outbox failure type');
    }

    const terminal = '(:permanentFailure OR "attempts" >= "maxAttempts")';
    // Equal jitter: [half of capped exponential delay, full delay).
    // Bound the exponent before evaluating power to avoid overflow.
    const delay = 'LEAST(:maxDelayMs, :baseDelayMs * power(2.0, LEAST(GREATEST("attempts" - 1, 0), 30)))';

    const result = await this.ownedEventUpdate(ownership)
      .set({
        status: () =>
          `CASE WHEN ${terminal} THEN CAST(:failed AS "outbox_event_status_enum")
            ELSE CAST(:pending AS "outbox_event_status_enum") END`,
        nextAttemptAt: () =>
          `CASE WHEN ${terminal} THEN NULL
            ELSE clock_timestamp() + (${delay} * (0.5 + random() * 0.5)) * interval '1 millisecond' END`,
        failureType: failure.failureType,
        lastError: failure.lastError,
        claimedBy: null,
        claimedAt: null,
        leaseExpiresAt: null,
      })
      .setParameters({
        permanentFailure: failure.failureType === FailureType.PERMANENT,
        failed: OutboxStatus.FAILED,
        pending: OutboxStatus.PENDING,
        baseDelayMs: 10000,
        maxDelayMs: 60000,
      })
      .execute();

    return this.transitionResult(result);
  }

  private ownedEventUpdate(ownership: OutboxOwnership) {
    return this.dataSource
      .createQueryBuilder()
      .update(OutboxEvent)
      .where('"id" = :eventId', { eventId: ownership.eventId })
      .andWhere('"status" = :processing', { processing: OutboxStatus.PROCESSING })
      .andWhere('"claimedBy" = :dispatcherId', { dispatcherId: ownership.dispatcherId })
      .andWhere('"claimVersion" = :claimVersion', { claimVersion: ownership.claimVersion })
      .andWhere('"leaseExpiresAt" > clock_timestamp()');
  }

  private transitionResult(result: UpdateResult): OutboxTransitionResult {
    return { outcome: result.affected === 1 ? 'APPLIED' : 'REJECTED' };
  }

  private async findEligibleEvents(manager: EntityManager, batchSize: number, eventType: OutboxEventType): Promise<OutboxEvent[]> {
    return manager
      .getRepository(OutboxEvent)
      .createQueryBuilder('event')
      .where('event.attempts < event.maxAttempts')
      .andWhere('event.eventType = :eventType', { eventType })
      .andWhere(
        new Brackets((qb) => {
          qb.where('event.status = :pending AND (event.nextAttemptAt IS NULL OR event.nextAttemptAt <= statement_timestamp())', {
            pending: OutboxStatus.PENDING,
          }).orWhere('event.status = :processing AND event.leaseExpiresAt <= statement_timestamp()', {
            processing: OutboxStatus.PROCESSING,
          });
        }),
      )
      .orderBy('event.createdAt', 'ASC')
      .addOrderBy('event.id', 'ASC')
      .take(batchSize)
      .setLock('pessimistic_write')
      .setOnLocked('skip_locked')
      .getMany();
  }

  private async failExhaustedEvents(manager: EntityManager, batchSize: number, eventType: OutboxEventType): Promise<void> {
    // Bound cleanup work and skip rows owned by another claim transaction.
    const events = await manager
      .getRepository(OutboxEvent)
      .createQueryBuilder('event')
      .where('event.status = :processing', {
        processing: OutboxStatus.PROCESSING,
      })
      .andWhere('event.eventType = :eventType', { eventType })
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
