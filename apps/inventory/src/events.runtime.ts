import { type OnApplicationShutdown, Inject, Injectable, type OnApplicationBootstrap } from '@nestjs/common'
import { TOPICS } from '@eop/contracts'
import { EventRuntime } from '@eop/outbox'
import { CONFIG, type InventoryConfig } from './config.js'
import { DB, type Db, inTransaction } from './db.js'
import { Reservations } from './reservations.js'

@Injectable()
export class InventoryEvents implements OnApplicationBootstrap, OnApplicationShutdown {
  private readonly runtime: EventRuntime

  constructor(@Inject(DB) db: Db, @Inject(CONFIG) config: InventoryConfig, reservations: Reservations) {
    this.runtime = new EventRuntime({
      service: 'inventory',
      brokers: config.brokers,
      login: config.kafkaLogin,
      createTopics: config.KAFKA_CREATE_TOPICS,
      transaction: inTransaction(db),
      consume: { groupId: 'inventory', topics: [TOPICS.orders], handler: (event) => reservations.handle(event) },
    })
  }

  get ready(): boolean {
    return this.runtime.ready
  }

  onApplicationBootstrap(): Promise<void> {
    return this.runtime.start()
  }

  onApplicationShutdown(): Promise<void> {
    return this.runtime.stop()
  }
}
