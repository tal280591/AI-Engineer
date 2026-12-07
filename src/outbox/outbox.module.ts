import { DynamicModule, Module } from '@nestjs/common';
import { OUTBOX_DISPATCHER_OPTIONS, OutboxDispatcherOptions, validateDispatcherOptions } from './outbox-dispatcher.options';
import { DiscoveryModule } from '@nestjs/core';
import { OutboxHandlerRegistry } from './outbox-handler.registry';
import { TypeOrmModule } from '@nestjs/typeorm';
import { OutboxEvent } from './entities/outbox-event.entity';
import { OutboxService } from './outbox.service';

@Module({
  imports: [TypeOrmModule.forFeature([OutboxEvent]), DiscoveryModule],
  providers: [OutboxService, OutboxHandlerRegistry],
  exports: [OutboxService, OutboxHandlerRegistry],
})
export class OutboxModule {
  static register(options: OutboxDispatcherOptions): DynamicModule {
    return {
      module: OutboxModule,
      providers: [{ provide: OUTBOX_DISPATCHER_OPTIONS, useValue: validateDispatcherOptions(options) }],
      exports: [OUTBOX_DISPATCHER_OPTIONS],
    };
  }
}
