import { Controller, Get, Inject, NotFoundException, Param } from '@nestjs/common'
import { ApiTags } from '@nestjs/swagger'
import { z } from 'zod'
import { DB, type Db } from './db.js'

@ApiTags('payments')
@Controller('payments')
export class PaymentsController {
  constructor(@Inject(DB) private readonly db: Db) {}

  @Get(':orderId')
  async get(@Param('orderId', { schema: z.uuid() }) orderId: string) {
    const payment = await this.db.payment.findUnique({ where: { orderId } })
    if (!payment) throw new NotFoundException(`no payment for order ${orderId}`)
    return payment
  }
}
