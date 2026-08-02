import {
  Column,
  Entity,
  JoinColumn,
  OneToMany,
  OneToOne,
  PrimaryGeneratedColumn,
} from 'typeorm';

import { Job } from '../../jobs/entities/job.entity';
import { ExecutionStep } from './execution-step.entity';
import { WorkflowType } from '../workflow-registry';

export type ExecutionStatus = 'PENDING' | 'RUNNING' | 'DONE' | 'FAILED';

/**
 * Persistent orchestration plan for a job.
 *
 * This entity is intentionally generic:
 * it does not know whether the workload is a document, email, invoice,
 * repository, support ticket, or any future input type.
 */
@Entity()
export class ExecutionPlan {
  @PrimaryGeneratedColumn('uuid')
  id: string;

  /**
   * The registered workflow this plan follows.
   * Example today: DOCUMENT_ANALYSIS.
   */
  @Column()
  workflowType: WorkflowType;

  @Column({ default: 'PENDING' })
  status: ExecutionStatus;

  @OneToOne(() => Job, (job) => job.executionPlan)
  @JoinColumn()
  job: Job;

  @OneToMany(() => ExecutionStep, (step) => step.plan)
  steps: ExecutionStep[];

  @Column({ type: 'timestamp' })
  createdAt: Date;

  @Column({ nullable: true, type: 'timestamp' })
  startedAt: Date | null;

  @Column({ nullable: true, type: 'timestamp' })
  completedAt: Date | null;

  @Column({ nullable: true, type: 'timestamp' })
  failedAt: Date | null;
}
