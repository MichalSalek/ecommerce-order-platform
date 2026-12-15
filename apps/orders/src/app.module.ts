import { type DynamicModule, Inject, Module, type OnApplicationShutdown } from '@nestjs/common'
import { CONFIG, type OrdersConfig } from './config.js'
import { createDb, DB, type Db } from './db.js'
import { OrdersEvents } from './events.runtime.js'
import { HealthController, READINESS } from './health.controller.js'
import { OrderSaga } from './order-saga.js'
import { OrdersController } from './orders.controller.js'
import { OrdersService } from './orders.service.js'
import { FlashSales } from './flash-sales.js'
import { FlashSalesController } from './flash-sales.controller.js'
import { noHint, redisHint, SOLD_OUT_HINT, type SoldOutHint } from './sold-out-hint.js'

@Module({})
export class AppModule implements OnApplicationShutdown {
  constructor(
    @Inject(DB) private readonly db: Db,
    @Inject(SOLD_OUT_HINT) private readonly hint: SoldOutHint,
  ) {}

  static register(config: OrdersConfig): DynamicModule {
    return {
      module: AppModule,
      controllers: [OrdersController, FlashSalesController, HealthController],
      providers: [
        { provide: CONFIG, useValue: config },
        { provide: DB, useFactory: () => createDb(config.DATABASE_URL) },
        {
          provide: SOLD_OUT_HINT,
          useFactory: () => (config.REDIS_URL ? redisHint(config.REDIS_URL, config.REDIS_PASSWORD) : noHint),
        },
        FlashSales,
        OrdersService,
        OrderSaga,
        OrdersEvents,
        { provide: READINESS, useExisting: OrdersEvents },
      ],
    }
  }

  async onApplicationShutdown(): Promise<void> {
    await this.hint.close()
    await this.db.$disconnect()
  }
}
