import { SetMetadata } from '@nestjs/common';
import { OutboxEventType } from './outbox.types';

export const OUTBOX_HANDLER_METADATA = 'outbox:handler';

export const OutboxEventHandler = (eventType: OutboxEventType) => SetMetadata(OUTBOX_HANDLER_METADATA, eventType);
