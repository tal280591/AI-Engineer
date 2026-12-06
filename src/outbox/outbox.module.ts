import { Module } from '@nestjs/common';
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
export class OutboxModule {}
