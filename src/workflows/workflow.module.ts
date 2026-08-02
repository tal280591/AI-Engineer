import { Module } from '@nestjs/common';
import { TypeOrmModule } from '@nestjs/typeorm';

import { ExecutionPlan } from './entities/execution-plan.entity';
import { ExecutionStep } from './entities/execution-step.entity';
import { PlannerService } from './planner.service';

@Module({
  imports: [TypeOrmModule.forFeature([ExecutionPlan, ExecutionStep])],
  providers: [PlannerService],
  exports: [PlannerService],
})
export class WorkflowsModule {}
