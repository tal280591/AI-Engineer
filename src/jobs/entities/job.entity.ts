import { Column, Entity, OneToMany, OneToOne, PrimaryColumn } from 'typeorm';
import { Chunk } from '../../chunks/entities/chunk.entity';
import { ExecutionPlan } from '../../workflows/entities/execution-plan.entity';

export type JobStatus = 'pending' | 'running' | 'synthesis_pending' | 'synthesizing' | 'completed' | 'failed';

@Entity()
export class Job {
  @PrimaryColumn('uuid')
  id: string;

  @Column({ default: 'pending' })
  status: JobStatus;

  @Column({ default: 0 })
  totalChunks: number;

  @Column({ default: 0 })
  completedChunks: number;

  @Column({ default: 0 })
  totalInputTokens: number;

  @Column({ default: 0 })
  totalOutputTokens: number;

  @Column({ nullable: true, type: 'text' })
  finalSummary: string | null;

  @Column({ default: 0 })
  finalSummaryInputTokens: number;

  @Column({ default: 0 })
  finalSummaryOutputTokens: number;

  @Column({ default: 0 })
  synthesisAttempts: number;

  @Column({ type: 'uuid', nullable: true })
  synthesisExecutionToken: string | null;

  @Column({ type: 'timestamptz', nullable: true })
  synthesisLeaseExpiresAt: Date | null;

  @Column({ type: 'timestamptz', nullable: true })
  synthesisNextAttemptAt: Date | null;

  @Column({ default: 3 })
  synthesisMaxAttempts: number;

  @Column({ nullable: true, type: 'text' })
  synthesisLastError: string | null;

  @Column({ nullable: true, type: 'timestamp' })
  synthesisStartedAt: Date | null;

  @Column({ nullable: true, type: 'timestamp' })
  synthesisCompletedAt: Date | null;

  @Column({ nullable: true, type: 'timestamp' })
  synthesisFailedAt: Date | null;

  @Column({ nullable: true, type: 'text' })
  lastError: string | null;

  @Column({ nullable: true, type: 'timestamp' })
  startedAt: Date | null;

  @Column({ nullable: true, type: 'timestamp' })
  completedAt: Date | null;

  @Column({ nullable: true, type: 'timestamp' })
  failedAt: Date | null;

  @OneToMany(() => Chunk, (chunk) => chunk.job)
  chunks: Chunk[];

  @OneToOne(() => ExecutionPlan, (plan) => plan.job)
  executionPlan: ExecutionPlan;
}
