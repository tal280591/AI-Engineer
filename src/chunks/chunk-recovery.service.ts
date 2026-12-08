import { BeforeApplicationShutdown, Injectable, Logger, OnApplicationBootstrap } from '@nestjs/common';
import { InjectQueue } from '@nestjs/bullmq';
import { Queue } from 'bullmq';
import { randomUUID } from 'crypto';
import { DataSource } from 'typeorm';
import { ChunksService } from './chunks.service';
import { Chunk } from './entities/chunk.entity';

@Injectable()
export class ChunkRecoveryService implements OnApplicationBootstrap, BeforeApplicationShutdown {
  private readonly logger = new Logger(ChunkRecoveryService.name);
  private timer?: ReturnType<typeof setTimeout>;
  private active?: Promise<void>;
  private stopped = false;

  constructor(
    private readonly dataSource: DataSource,
    @InjectQueue('analysis') private readonly queue: Queue,
    private readonly chunks: ChunksService,
  ) {}

  onApplicationBootstrap(): void {
    if (process.env.CHUNK_RECOVERY_ENABLED === 'false') return;
    this.schedule();
  }

  async beforeApplicationShutdown(): Promise<void> {
    this.stopped = true;
    clearTimeout(this.timer);
    await this.active;
  }

  private schedule(): void {
    if (this.stopped) return;
    this.timer = setTimeout(() => {
      this.active = this.recoverBatch()
        .catch((error: unknown) => this.logger.error('Chunk recovery failed', String(error)))
        .finally(() => this.schedule());
    }, 5000);
  }

  async recoverBatch(): Promise<void> {
    const { terminal, deliveries } = await this.dataSource.transaction(async (manager) => {
      const repo = manager.getRepository(Chunk);
      const rows = await repo
        .createQueryBuilder('chunk')
        .where(
          `(
          (chunk.status = 'running' AND (chunk."leaseExpiresAt" <= statement_timestamp() OR chunk."leaseExpiresAt" IS NULL))
          OR (chunk.status IN ('pending', 'failed') AND chunk.attempts < chunk."maxAttempts"
            AND (chunk."nextRecoveryAt" IS NULL OR chunk."nextRecoveryAt" <= statement_timestamp()))
        )`,
        )
        .orderBy('chunk.nextRecoveryAt', 'ASC', 'NULLS FIRST')
        .addOrderBy('chunk.id', 'ASC')
        .take(50)
        .setLock('pessimistic_write')
        .setOnLocked('skip_locked')
        .getMany();
      const terminal: string[] = [];
      const deliveries: { jobId: string; chunkId: string; attempts: number }[] = [];
      for (const row of rows) {
        const chunk = await repo.findOneOrFail({ where: { id: row.id }, relations: ['job'] });
        await repo.update(chunk.id, {
          ...(chunk.status === 'running'
            ? { status: 'failed' as const, failedAt: () => 'clock_timestamp()', leaseExpiresAt: null, lastError: 'Execution lease expired' }
            : {}),
          nextRecoveryAt: () => "clock_timestamp() + interval '1 minute'",
        });
        if (chunk.attempts >= chunk.maxAttempts) {
          terminal.push(chunk.id);
        } else {
          deliveries.push({ jobId: chunk.job.id, chunkId: chunk.id, attempts: chunk.maxAttempts - chunk.attempts });
        }
      }
      return { terminal, deliveries };
    });
    // Publication happens after commit. Unclaimed chunks become eligible again when the cooldown expires.
    if (deliveries.length > 0) {
      try {
        await this.queue.addBulk(
          deliveries.map(({ jobId, chunkId, attempts }) => ({
            name: 'analyze-chunk',
            data: { jobId, chunkId },
            opts: {
              jobId: `recovery-${chunkId}-${randomUUID()}`,
              attempts,
              backoff: { type: 'exponential', delay: 1000 },
            },
          })),
        );
      } catch (error) {
        this.logger.error('Recovery publication failed; chunks remain eligible for reconciliation', String(error));
      }
    }
    for (const chunkId of terminal) await this.chunks.finalizeJobForChunk(chunkId);
  }
}
