import { Column, Entity, ManyToOne, PrimaryGeneratedColumn } from 'typeorm';

import { ExecutionPlan, ExecutionStatus } from './execution-plan.entity';
import { StepType } from '../workflow-registry';

/**
 * One durable step inside an execution plan.
 *
 * Future resume logic will use these rows to decide:
 * - what already completed
 * - what failed
 * - what can be retried
 * - where execution should continue
 */
@Entity()
export class ExecutionStep {
  @PrimaryGeneratedColumn('uuid')
  id: string;

  /**
   * Stable position inside the workflow.
   */
  @Column()
  order: number;

  /**
   * Generic orchestration step.
   *
   * The step name should describe orchestration intent,
   * not a specific implementation detail like "chunk".
   */
  @Column()
  type: StepType;

  @Column({ default: 'PENDING' })
  status: ExecutionStatus;

  @Column({ default: 0 })
  attempts: number;

  /**
   * Serialized metadata for observability and future resume.
   */
  @Column({ nullable: true, type: 'text' })
  input: string | null;

  @Column({ nullable: true, type: 'text' })
  output: string | null;

  @Column({ nullable: true, type: 'text' })
  error: string | null;

  @Column({ nullable: true, type: 'timestamp' })
  startedAt: Date | null;

  @Column({ nullable: true, type: 'timestamp' })
  completedAt: Date | null;

  @Column({ nullable: true, type: 'timestamp' })
  failedAt: Date | null;

  @ManyToOne(() => ExecutionPlan, (plan) => plan.steps)
  plan: ExecutionPlan;
}
