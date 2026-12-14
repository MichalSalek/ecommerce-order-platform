import { type DynamicModule, Inject, Module, type OnApplicationShutdown } from '@nestjs/common'
import { CONFIG, type OrdersConfig } from './config.js'
import { createDb, DB, type Db } from './db.js'
import { OrdersEvents } from './events.runtime.js'
import { HealthController, READINESS } from './health.controller.js'
import { OrderSaga } from './order-saga.js'
import { OrdersController } from './orders.controller.js'
import { OrdersService } from './orders.service.js'

@Module({})
export class AppModule implements OnApplicationShutdown {
  constructor(@Inject(DB) private readonly db: Db) {}

  static register(config: OrdersConfig): DynamicModule {
    return {
      module: AppModule,
      controllers: [OrdersController, HealthController],
      providers: [
        { provide: CONFIG, useValue: config },
        { provide: DB, useFactory: () => createDb(config.DATABASE_URL) },
        OrdersService,
        OrderSaga,
        OrdersEvents,
        { provide: READINESS, useExisting: OrdersEvents },
      ],
    }
  }

  onApplicationShutdown(): Promise<void> {
    return this.db.$disconnect()
  }
}
