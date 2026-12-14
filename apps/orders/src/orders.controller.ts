import {
  BadRequestException,
  Body,
  Controller,
  Get,
  Headers,
  HttpStatus,
  Inject,
  Param,
  Post,
  Res,
} from '@nestjs/common'
import { ApiBody, ApiHeader, ApiTags } from '@nestjs/swagger'
import type { Response } from 'express'
import { z } from 'zod'
import { DB, type Db } from './db.js'
import { OrdersService, type OrderView } from './orders.service.js'

const placeOrderBody = z.object({
  customerId: z.string().min(1).max(64),
  items: z
    .array(z.object({ sku: z.string().min(1).max(64), quantity: z.number().int().min(1).max(10) }))
    .min(1)
    .max(20),
})
const idempotencyKey = z.string().min(8).max(100)

@ApiTags('orders')
@Controller()
export class OrdersController {
  constructor(
    private readonly orders: OrdersService,
    @Inject(DB) private readonly db: Db,
  ) {}

  @Post('orders')
  @ApiHeader({ name: 'Idempotency-Key', required: true, description: '8 to 100 characters, unique per order attempt' })
  @ApiBody({ schema: z.toJSONSchema(placeOrderBody) as object })
  async place(
    @Headers('idempotency-key') key: string | undefined,
    @Body({ schema: placeOrderBody }) body: z.infer<typeof placeOrderBody>,
    @Res({ passthrough: true }) res: Response,
  ): Promise<OrderView> {
    const parsedKey = idempotencyKey.safeParse(key)
    if (!parsedKey.success) throw new BadRequestException('Idempotency-Key header (8 to 100 characters) is required')
    const { order, created } = await this.orders.place(parsedKey.data, body)
    res.status(created ? HttpStatus.CREATED : HttpStatus.OK)
    return order
  }

  @Get('orders/:id')
  get(@Param('id', { schema: z.uuid() }) id: string): Promise<OrderView> {
    return this.orders.get(id)
  }

  @Get('products')
  products() {
    return this.db.product.findMany({ orderBy: { sku: 'asc' } })
  }
}
