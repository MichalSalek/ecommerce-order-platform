import { Body, Controller, Get, Inject, NotFoundException, Param, Put } from '@nestjs/common'
import { ApiTags } from '@nestjs/swagger'
import { z } from 'zod'
import { DB, type Db } from './db.js'

const sku = z.string().min(1).max(64)

// Read and set stock levels. Setting is an operator action used by the demo and the load tests to
// prepare a flash sale. There is no authentication yet, so on kind the gateway exposes it like
// every other route (see Limits in the README).
@ApiTags('stock')
@Controller('stock')
export class StockController {
  constructor(@Inject(DB) private readonly db: Db) {}

  @Get(':sku')
  async get(@Param('sku', { schema: sku }) id: string) {
    const stock = await this.db.stock.findUnique({ where: { sku: id } })
    if (!stock) throw new NotFoundException(`sku ${id} not found`)
    return stock
  }

  @Put(':sku')
  set(
    @Param('sku', { schema: sku }) id: string,
    @Body({ schema: z.object({ available: z.number().int().min(0).max(1_000_000) }) }) body: { available: number },
  ) {
    return this.db.stock.upsert({
      where: { sku: id },
      create: { sku: id, available: body.available },
      update: { available: body.available },
    })
  }
}
