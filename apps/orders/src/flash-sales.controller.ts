import { Body, Controller, Delete, Get, Param, Put } from '@nestjs/common'
import { ApiBody, ApiTags } from '@nestjs/swagger'
import { z } from 'zod'
import { FlashSales, type FlashSaleView } from './flash-sales.js'

const openBody = z.object({ units: z.number().int().min(0).max(1_000_000) })
const sku = z.string().min(1).max(64)

// An operator tool for the demo, like PUT /stock: there is no authentication yet.
@ApiTags('flash sales')
@Controller('flash-sales')
export class FlashSalesController {
  constructor(private readonly sales: FlashSales) {}

  @Put(':sku')
  @ApiBody({ schema: z.toJSONSchema(openBody) as object })
  open(
    @Param('sku', { schema: sku }) id: string,
    @Body({ schema: openBody }) body: z.infer<typeof openBody>,
  ): Promise<FlashSaleView> {
    return this.sales.open(id, body.units)
  }

  @Get(':sku')
  get(@Param('sku', { schema: sku }) id: string): Promise<FlashSaleView> {
    return this.sales.get(id)
  }

  @Delete(':sku')
  close(@Param('sku', { schema: sku }) id: string): Promise<FlashSaleView> {
    return this.sales.close(id)
  }
}
