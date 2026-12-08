import { Injectable } from '@nestjs/common';
import { InjectRepository } from '@nestjs/typeorm';
import { Repository } from 'typeorm';
import { randomUUID } from 'node:crypto';
import { Chunk } from './entities/chunk.entity';
import { AIResponse } from '../ai/ai.interface';

@Injectable()
export class ChunkExecutionService {
  constructor(@InjectRepository(Chunk) private readonly repo: Repository<Chunk>) {}

  async claim(id: string): Promise<Chunk | null> {
    const result = await this.repo
      .createQueryBuilder()
      .update(Chunk)
      .set({
        status: 'processing',
        attempts: () => '"attempts" + 1',
        executionToken: randomUUID(),
        startedAt: () => 'clock_timestamp()',
        leaseExpiresAt: () => "clock_timestamp() + interval '60 seconds'",
        nextAttemptAt: null,
        failedAt: null,
      })
      .where('id = :id', { id })
      .andWhere('attempts < "maxAttempts"')
      .andWhere(
        `((status = 'pending' AND "nextAttemptAt" <= clock_timestamp())
        OR (status = 'processing' AND "leaseExpiresAt" <= clock_timestamp()))`,
      )
      .returning('*')
      .execute();
    return (result.raw as Chunk[])[0] ?? null;
  }

  private owned(id: string, token: string) {
    return this.repo
      .createQueryBuilder()
      .update(Chunk)
      .where('id = :id', { id })
      .andWhere("status = 'processing'")
      .andWhere('"executionToken" = :token', { token })
      .andWhere('"leaseExpiresAt" > clock_timestamp()');
  }

  async complete(id: string, token: string, response: AIResponse): Promise<boolean> {
    const result = await this.owned(id, token)
      .set({
        status: 'completed',
        summary: response.content,
        inputTokens: response.inputTokens,
        outputTokens: response.outputTokens,
        completedAt: () => 'clock_timestamp()',
        lastError: null,
        executionToken: null,
        leaseExpiresAt: null,
        nextAttemptAt: null,
      })
      .execute();
    return result.affected === 1;
  }

  async fail(chunk: Chunk, error: string, retryable: boolean): Promise<boolean> {
    if (!chunk.executionToken) return false;
    const retry = retryable && chunk.attempts < chunk.maxAttempts;
    const delay = Math.min(30000, 1000 * 2 ** Math.min(chunk.attempts - 1, 5));
    const result = await this.owned(chunk.id, chunk.executionToken)
      .set({
        status: retry ? 'pending' : 'failed',
        lastError: error,
        executionToken: null,
        leaseExpiresAt: null,
        nextAttemptAt: retry ? () => "clock_timestamp() + (:delay * interval '1 millisecond')" : null,
        failedAt: retry ? null : () => 'clock_timestamp()',
      })
      .setParameter('delay', delay)
      .execute();
    return result.affected === 1;
  }

  async expireExhausted(id: string): Promise<boolean> {
    const result = await this.repo
      .createQueryBuilder()
      .update(Chunk)
      .set({
        status: 'failed',
        executionToken: null,
        leaseExpiresAt: null,
        nextAttemptAt: null,
        failedAt: () => 'clock_timestamp()',
        lastError: 'Execution lease expired after final attempt',
      })
      .where('id = :id', { id })
      .andWhere('attempts >= "maxAttempts"')
      .andWhere('status = \'processing\' AND "leaseExpiresAt" <= clock_timestamp()')
      .execute();
    return result.affected === 1;
  }

  async inspect(id: string): Promise<Chunk | null> {
    return this.repo.findOneBy({ id });
  }
}
