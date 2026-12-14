import { type BeforeApplicationShutdown, Inject, Injectable, type OnApplicationBootstrap } from '@nestjs/common'
import { TOPICS } from '@eop/contracts'
import { EventRuntime } from '@eop/outbox'
import { CONFIG, type PaymentsConfig } from './config.js'
import { DB, type Db, inTransaction } from './db.js'
import { Payments } from './payments.js'

@Injectable()
export class PaymentsEvents implements OnApplicationBootstrap, BeforeApplicationShutdown {
  private readonly runtime: EventRuntime

  constructor(@Inject(DB) db: Db, @Inject(CONFIG) config: PaymentsConfig, payments: Payments) {
    this.runtime = new EventRuntime({
      service: 'payments',
      brokers: config.brokers,
      createTopics: config.KAFKA_CREATE_TOPICS,
      transaction: inTransaction(db),
      consume: {
        groupId: 'payments',
        topics: [TOPICS.inventory, TOPICS.orders],
        handler: (event) => payments.handle(event),
      },
    })
  }

  get ready(): boolean {
    return this.runtime.ready
  }

  onApplicationBootstrap(): Promise<void> {
    return this.runtime.start()
  }

  beforeApplicationShutdown(): Promise<void> {
    return this.runtime.stop()
  }
}
