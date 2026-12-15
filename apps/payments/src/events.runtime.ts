import { type OnApplicationShutdown, Inject, Injectable, type OnApplicationBootstrap } from '@nestjs/common'
import { TOPICS } from '@eop/contracts'
import { EventRuntime } from '@eop/outbox'
import { CONFIG, type PaymentsConfig } from './config.js'
import { DB, type Db, inTransaction } from './db.js'
import { Payments } from './payments.js'
import { PaymentWorker } from './worker.js'

@Injectable()
export class PaymentsEvents implements OnApplicationBootstrap, OnApplicationShutdown {
  private readonly runtime: EventRuntime

  constructor(@Inject(DB) db: Db, @Inject(CONFIG) config: PaymentsConfig, payments: Payments) {
    this.runtime = new EventRuntime({
      service: 'payments',
      brokers: config.brokers,
      login: config.kafkaLogin,
      createTopics: config.KAFKA_CREATE_TOPICS,
      transaction: inTransaction(db),
      consume: {
        groupId: 'payments',
        topics: [TOPICS.inventory, TOPICS.orders],
        handler: (event) => payments.handle(event),
      },
      jobs: [{ name: 'measuring the payments backlog', everyMs: 5_000, run: () => payments.measure() }],
      workers: [
        new PaymentWorker(payments, {
          pollMs: config.PAYMENT_POLL_MS,
          concurrency: config.PAYMENT_CONCURRENCY,
          leaseMs: 30_000,
        }),
      ],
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
