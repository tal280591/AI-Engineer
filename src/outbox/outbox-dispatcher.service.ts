import { Inject, Injectable, OnApplicationBootstrap } from '@nestjs/common';
import { randomUUID } from 'node:crypto';
import { OutboxService } from './outbox.service';
import { OutboxHandlerRegistry } from './outbox-handler.registry';
import { OutboxHandler } from './outbox-handler.interface';
import { OUTBOX_DISPATCHER_OPTIONS, OutboxDispatcherOptions } from './outbox-dispatcher.options';

@Injectable()
export class OutboxDispatcher implements OnApplicationBootstrap {
  private readonly dispatcherId = randomUUID();
  private handler!: OutboxHandler;
  private running = false;

  constructor(
    private readonly outboxService: OutboxService,
    private readonly registry: OutboxHandlerRegistry,
    @Inject(OUTBOX_DISPATCHER_OPTIONS)
    private readonly options: OutboxDispatcherOptions,
  ) {}

  onApplicationBootstrap(): void {
    if (!this.options.enabled) return;

    this.handler = this.registry.getHandler(this.options.eventType);
    this.running = true;
  }
}
