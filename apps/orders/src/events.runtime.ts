import { type OnApplicationShutdown, Inject, Injectable, type OnApplicationBootstrap } from '@nestjs/common'
import { TOPICS } from '@eop/contracts'
import { EventRuntime } from '@eop/outbox'
import { CONFIG, type OrdersConfig } from './config.js'
import { DB, type Db, inTransaction } from './db.js'
import { OrderSaga } from './order-saga.js'

@Injectable()
export class OrdersEvents implements OnApplicationBootstrap, OnApplicationShutdown {
  private readonly runtime: EventRuntime

  constructor(@Inject(DB) db: Db, @Inject(CONFIG) config: OrdersConfig, saga: OrderSaga) {
    this.runtime = new EventRuntime({
      service: 'orders',
      brokers: config.brokers,
      login: config.kafkaLogin,
      createTopics: config.KAFKA_CREATE_TOPICS,
      transaction: inTransaction(db),
      consume: {
        groupId: 'orders',
        topics: [TOPICS.inventory, TOPICS.payments],
        handler: (event) => saga.handle(event),
      },
      jobs: [{ name: 'cancel-expired-orders', everyMs: 1000, run: () => saga.cancelExpired() }],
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
