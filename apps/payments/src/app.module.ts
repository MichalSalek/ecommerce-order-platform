import { type DynamicModule, Inject, Module, type OnApplicationShutdown } from '@nestjs/common'
import { CONFIG, type PaymentsConfig } from './config.js'
import { createDb, DB, type Db } from './db.js'
import { PaymentsEvents } from './events.runtime.js'
import { HealthController, READINESS } from './health.controller.js'
import { Payments } from './payments.js'
import { PaymentsController } from './payments.controller.js'
import { FakePaymentProvider, PAYMENT_PROVIDER } from './provider.js'

@Module({})
export class AppModule implements OnApplicationShutdown {
  constructor(@Inject(DB) private readonly db: Db) {}

  static register(config: PaymentsConfig): DynamicModule {
    return {
      module: AppModule,
      controllers: [PaymentsController, HealthController],
      providers: [
        { provide: CONFIG, useValue: config },
        { provide: DB, useFactory: () => createDb(config.DATABASE_URL) },
        {
          provide: PAYMENT_PROVIDER,
          useFactory: (db: Db) => new FakePaymentProvider(db, config.PAYMENT_LATENCY_MS, config.PAYMENT_SLOW_MS),
          inject: [DB],
        },
        Payments,
        PaymentsEvents,
        { provide: READINESS, useExisting: PaymentsEvents },
      ],
    }
  }

  onApplicationShutdown(): Promise<void> {
    return this.db.$disconnect()
  }
}
