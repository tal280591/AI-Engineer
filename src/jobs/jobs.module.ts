import { JobSynthesisExecutionService } from './job-synthesis-execution.service';
import { WorkflowOrchestratorService } from '../workflows/workflow-orchestrator.service';
import { ChunkTerminatedHandler } from '../workflows/chunk-terminated.handler';
import { DispatchSynthesisHandler } from './dispatch-synthesis.handler';
import { Module } from '@nestjs/common';
import { TypeOrmModule } from '@nestjs/typeorm';
import { BullModule } from '@nestjs/bullmq';

import { OutboxModule } from '../outbox/outbox.module';
import { AiModule } from '../ai/ai.module';
import { Chunk } from '../chunks/entities/chunk.entity';
import { DispatchChunksHandler } from './dispatch-chunks.handler';
import { JobsService } from './jobs.service';
import { JobsController } from './jobs.controller';
import { Job } from './entities/job.entity';
import { Idempotency } from './entities/idempotency.entity';
import { JOB_SYNTHESIS_QUEUE_NAME } from './job-synthesis.constants';
import { JobSynthesisProcessor } from './job-synthesis.processor';
import { JobSynthesisService } from './job-synthesis.service';
import { WorkflowsModule } from '../workflows/workflow.module';

/**
 * Owns the public jobs API and job creation workflow.
 *
 * Phase 2 mapping:
 * - Workflow: creates the parent job and its chunk records.
 * - Tools: enqueues chunk work and processes job-level synthesis work.
 * - Memory: stores job, chunk, and idempotency records.
 * - Guardrails: preserves POST /jobs idempotency and retries final synthesis
 *   without reprocessing completed chunks.
 */
@Module({
  imports: [
    TypeOrmModule.forFeature([Job, Chunk, Idempotency]),
    BullModule.registerQueue({ name: 'analysis' }),
    BullModule.registerQueue({ name: JOB_SYNTHESIS_QUEUE_NAME }),
    AiModule,
    WorkflowsModule,
    OutboxModule,
  ],
  providers: [
    JobsService,
    JobSynthesisProcessor,
    JobSynthesisService,
    JobSynthesisExecutionService,
    DispatchChunksHandler,
    WorkflowOrchestratorService,
    ChunkTerminatedHandler,
    DispatchSynthesisHandler,
  ],
  controllers: [JobsController],
})
export class JobsModule {}
