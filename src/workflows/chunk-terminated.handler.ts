import { Injectable } from '@nestjs/common';
import { OutboxEvent } from '../outbox/entities/outbox-event.entity';
import { OutboxEventHandler } from '../outbox/outbox-handler.decorator';
import { OutboxHandler } from '../outbox/outbox-handler.interface';
import { OutboxEventType } from '../outbox/outbox.types';
import { WorkflowOrchestratorService } from './workflow-orchestrator.service';

@Injectable()
@OutboxEventHandler(OutboxEventType.CHUNK_TERMINATED)
export class ChunkTerminatedHandler implements OutboxHandler {
  constructor(private readonly orchestrator: WorkflowOrchestratorService) {}
  async execute(event: OutboxEvent, signal: AbortSignal): Promise<void> {
    const { jobId } = event.payload;
    if (typeof jobId !== 'string' || !jobId.trim()) throw new Error('Missing jobId');
    signal.throwIfAborted();
    await this.orchestrator.evaluate(jobId);
  }
}
