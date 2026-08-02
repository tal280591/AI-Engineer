import { Injectable } from '@nestjs/common';
import { EntityManager } from 'typeorm';

import { Job } from '../jobs/entities/job.entity';
import {
  ExecutionPlan,
  ExecutionStatus,
} from './entities/execution-plan.entity';
import { ExecutionStep } from './entities/execution-step.entity';
import {
  StepType,
  WorkflowType,
  WORKFLOW_DEFINITIONS,
} from './workflow-registry';

@Injectable()
export class PlannerService {
  /**
   * Creates a persisted execution plan for a registered workflow.
   *
   * We save the plan and steps explicitly instead of relying on cascade,
   * because this is orchestration state and we want predictable persistence.
   */
  async createPlan(
    workflowType: WorkflowType,
    job: Job,
    manager: EntityManager,
  ): Promise<ExecutionPlan> {
    const stepTypes = WORKFLOW_DEFINITIONS[workflowType];

    const plan = manager.create(ExecutionPlan, {
      job,
      workflowType,
      status: 'PENDING',
      createdAt: new Date(),
      startedAt: null,
      completedAt: null,
      failedAt: null,
    });

    const savedPlan = await manager.save(ExecutionPlan, plan);

    const steps = stepTypes.map((type: StepType, index: number) =>
      manager.create(ExecutionStep, {
        plan: savedPlan,
        order: index + 1,
        type,
        status: 'PENDING',
        attempts: 0,
        input: null,
        output: null,
        error: null,
        startedAt: null,
        completedAt: null,
        failedAt: null,
      }),
    );

    savedPlan.steps = await manager.save(ExecutionStep, steps);

    return savedPlan;
  }

  /**
   * Marks a workflow step as running for a specific job.
   *
   * This is runtime tracking only.
   * It does not decide whether the step is allowed to run yet.
   * A stricter state machine can be added later.
   */
  async markStepRunning(
    jobId: string,
    stepType: StepType,
    manager: EntityManager,
    input?: unknown,
  ): Promise<void> {
    await this.updateStep(jobId, stepType, manager, 'RUNNING', {
      input,
    });
  }

  /**
   * Marks a workflow step as done for a specific job.
   */
  async markStepDone(
    jobId: string,
    stepType: StepType,
    manager: EntityManager,
    output?: unknown,
  ): Promise<void> {
    await this.updateStep(jobId, stepType, manager, 'DONE', {
      output,
    });
  }

  /**
   * Marks a workflow step as failed for a specific job.
   */
  async markStepFailed(
    jobId: string,
    stepType: StepType,
    manager: EntityManager,
    error: unknown,
  ): Promise<void> {
    await this.updateStep(jobId, stepType, manager, 'FAILED', {
      error,
    });
  }

  /**
   * Centralized step update helper.
   *
   * We locate the step by job id + step type, because callers should not need
   * to know execution plan ids. The job remains the public execution handle.
   */
  private async updateStep(
    jobId: string,
    stepType: StepType,
    manager: EntityManager,
    status: ExecutionStatus,
    details: { input?: unknown; output?: unknown; error?: unknown } = {},
  ): Promise<void> {
    const step = await manager.findOne(ExecutionStep, {
      where: {
        plan: {
          job: { id: jobId },
        },
        type: stepType,
      },
      relations: ['plan', 'plan.job'],
    });

    if (!step) {
      throw new Error(`Execution step ${stepType} for job ${jobId} not found`);
    }

    const now = new Date();
    const wasAlreadyRunning = step.status === 'RUNNING';

    step.status = status;

    if (status === 'RUNNING') {
      if (!wasAlreadyRunning) {
        step.attempts += 1;
      }

      step.startedAt ??= now;
      step.completedAt = null;
      step.failedAt = null;
      step.error = null;

      step.plan.status = 'RUNNING';
      step.plan.startedAt ??= now;
      step.plan.completedAt = null;
      step.plan.failedAt = null;
    }

    if (status === 'DONE') {
      step.completedAt = now;
      step.failedAt = null;
      step.error = null;

      if (details.output !== undefined) {
        step.output = this.serialize(details.output);
      }
    }

    if (status === 'FAILED') {
      step.failedAt = now;
      step.completedAt = null;
      step.error = this.serialize(details.error);

      step.plan.status = 'FAILED';
      step.plan.failedAt = now;
      step.plan.completedAt = null;
    }

    if (details.input !== undefined) {
      step.input = this.serialize(details.input);
    }

    await manager.save(ExecutionStep, step);

    await this.refreshPlanStatus(jobId, manager);
  }

  /**
   * Recalculates the parent plan status from its steps.
   *
   * This keeps plan.status derived from durable step state instead of trusting
   * the last caller.
   */
  private async refreshPlanStatus(
    jobId: string,
    manager: EntityManager,
  ): Promise<void> {
    const plan = await manager.findOne(ExecutionPlan, {
      where: { job: { id: jobId } },
      relations: ['steps', 'job'],
    });

    if (!plan) {
      throw new Error(`Execution plan for job ${jobId} not found`);
    }

    const now = new Date();

    if (plan.steps.some((step) => step.status === 'FAILED')) {
      plan.status = 'FAILED';
      plan.failedAt = now;
      plan.completedAt = null;
    } else if (plan.steps.every((step) => step.status === 'DONE')) {
      plan.status = 'DONE';
      plan.completedAt = now;
      plan.failedAt = null;
    } else if (plan.steps.some((step) => step.status === 'RUNNING')) {
      plan.status = 'RUNNING';
      plan.startedAt ??= now;
      plan.completedAt = null;
      plan.failedAt = null;
    } else if (plan.steps.some((step) => step.status === 'DONE')) {
      plan.status = 'RUNNING';
      plan.startedAt ??= now;
      plan.completedAt = null;
      plan.failedAt = null;
    } else {
      plan.status = 'PENDING';
      plan.completedAt = null;
      plan.failedAt = null;
    }

    await manager.save(ExecutionPlan, plan);
  }

  /**
   * Stores step input/output/error as text so the plan remains inspectable.
   */
  private serialize(value: unknown): string {
    if (value instanceof Error) {
      return value.message;
    }

    if (typeof value === 'string') {
      return value;
    }

    return JSON.stringify(value);
  }
}
