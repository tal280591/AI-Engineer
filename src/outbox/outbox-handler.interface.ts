import { OutboxEvent } from './entities/outbox-event.entity';

export interface OutboxHandler {
  execute(event: OutboxEvent, signal: AbortSignal): Promise<void>;
}
