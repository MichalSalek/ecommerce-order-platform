import 'reflect-metadata'
import { NestFactory } from '@nestjs/core'
import { StandardSchemaValidationPipe } from '@nestjs/common'
import { DocumentBuilder, SwaggerModule } from '@nestjs/swagger'
import { collectProcessMetrics, installTelemetry, startTracing } from '@eop/telemetry'
import { AppModule } from './app.module.js'
import { loadConfig, type InventoryConfig } from './config.js'

export async function createApp(config: InventoryConfig) {
  const app = await NestFactory.create(AppModule.register(config), { logger: ['error', 'warn', 'log'] })
  installTelemetry(app)
  app.useGlobalPipes(new StandardSchemaValidationPipe())
  app.enableShutdownHooks()
  const document = SwaggerModule.createDocument(
    app,
    new DocumentBuilder().setTitle('inventory').setDescription('Stock levels and reservations').build(),
  )
  SwaggerModule.setup('docs', app, document)
  return app
}

if (import.meta.main) {
  startTracing('inventory')
  collectProcessMetrics()
  const config = loadConfig()
  const app = await createApp(config)
  await app.listen(config.PORT)
}
