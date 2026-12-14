import { type DynamicModule, Inject, Module, type OnApplicationShutdown } from '@nestjs/common'
import { CONFIG, type InventoryConfig } from './config.js'
import { createDb, DB, type Db } from './db.js'
import { InventoryEvents } from './events.runtime.js'
import { HealthController, READINESS } from './health.controller.js'
import { Reservations } from './reservations.js'
import { StockController } from './stock.controller.js'

@Module({})
export class AppModule implements OnApplicationShutdown {
  constructor(@Inject(DB) private readonly db: Db) {}

  static register(config: InventoryConfig, options: { events?: boolean } = {}): DynamicModule {
    return {
      module: AppModule,
      controllers: [StockController, HealthController],
      providers: [
        { provide: CONFIG, useValue: config },
        { provide: DB, useFactory: () => createDb(config.DATABASE_URL) },
        Reservations,
        ...(options.events === false ? [] : [InventoryEvents, { provide: READINESS, useExisting: InventoryEvents }]),
      ],
    }
  }

  onApplicationShutdown(): Promise<void> {
    return this.db.$disconnect()
  }
}
