import 'reflect-metadata'
import { NestFactory } from '@nestjs/core'
import { StandardSchemaValidationPipe } from '@nestjs/common'
import { DocumentBuilder, SwaggerModule } from '@nestjs/swagger'
import { AppModule } from './app.module.js'
import { loadConfig, type OrdersConfig } from './config.js'

export async function createApp(config: OrdersConfig) {
  const app = await NestFactory.create(AppModule.register(config), { logger: ['error', 'warn', 'log'] })
  app.useGlobalPipes(new StandardSchemaValidationPipe())
  app.enableShutdownHooks()
  const document = SwaggerModule.createDocument(
    app,
    new DocumentBuilder().setTitle('orders').setDescription('Order placement and status').build(),
  )
  SwaggerModule.setup('docs', app, document)
  return app
}

if (import.meta.main) {
  const config = loadConfig()
  const app = await createApp(config)
  await app.listen(config.PORT)
}
