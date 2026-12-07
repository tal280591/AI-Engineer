import { Injectable, OnModuleInit } from '@nestjs/common';
import { DiscoveryService, Reflector } from '@nestjs/core';
import { OutboxEventType } from './outbox.types';
import { OutboxHandler } from './outbox-handler.interface';
import { OUTBOX_HANDLER_METADATA } from './outbox-handler.decorator';

@Injectable()
export class OutboxHandlerRegistry implements OnModuleInit {
  private readonly handlers = new Map<OutboxEventType, OutboxHandler>();

  constructor(
    private readonly discoveryService: DiscoveryService,
    private readonly reflector: Reflector,
  ) {}

  onModuleInit(): void {
    for (const provider of this.discoveryService.getProviders()) {
      const { metatype } = provider;
      const instance: unknown = provider.instance;
      if (!metatype) continue;
      const eventType = this.reflector.get<OutboxEventType>(OUTBOX_HANDLER_METADATA, metatype);
      if (eventType === undefined) continue;
      if (
        !Object.values(OutboxEventType).includes(eventType) ||
        !provider.isDependencyTreeStatic() ||
        typeof instance !== 'object' ||
        instance === null ||
        !('execute' in instance) ||
        typeof instance.execute !== 'function'
      ) {
        throw new Error(`Invalid outbox handler: ${eventType}`);
      }
      if (this.handlers.has(eventType)) throw new Error(`Duplicate outbox handler: ${eventType}`);
      this.handlers.set(eventType, instance as OutboxHandler);
    }
  }

  getHandler(eventType: OutboxEventType): OutboxHandler {
    const handler = this.handlers.get(eventType);
    if (!handler) throw new Error(`Missing outbox handler: ${eventType}`);
    return handler;
  }

  validateHandlers(eventTypes: readonly OutboxEventType[]): void {
    for (const eventType of eventTypes) this.getHandler(eventType);
  }
}
