import { ConflictException, Inject, Injectable, NotFoundException } from '@nestjs/common'
import type { SqlClient } from '@eop/messaging'
import { DB, type Db } from './db.js'

export interface FlashSaleView {
  sku: string
  units: number
  remaining: number
  open: boolean
}

export class SoldOut extends Error {
  constructor(readonly sku: string) {
    super(`flash sale of ${sku} is sold out`)
  }
}

export const soldOutResponse = (sku: string) =>
  new ConflictException({ statusCode: 409, code: 'sold_out', message: `flash sale of ${sku} is sold out` })

// DECISION: the quota is a row in the orders database, not a counter in Redis. Taking it in the
// order's own transaction makes an order and its units one fact: no order without units, no units
// held by an order that was never written, and a retried request cannot take them twice. The units
// go back in the transaction that consumes the inventory event saying the stock was not sold, once.
@Injectable()
export class FlashSales {
  constructor(@Inject(DB) private readonly db: Db) {}

  // Opens the sale, or resets an open one, with this many units left.
  async open(sku: string, units: number): Promise<FlashSaleView> {
    const sale = await this.db.saleQuota.upsert({
      where: { sku },
      create: { sku, units, remaining: units },
      update: { units, remaining: units, open: true, updatedAt: new Date() },
    })
    return view(sale)
  }

  async close(sku: string): Promise<FlashSaleView> {
    const sale = await this.db.saleQuota.findUnique({ where: { sku } })
    if (!sale) throw new NotFoundException(`no flash sale of ${sku}`)
    return view(await this.db.saleQuota.update({ where: { sku }, data: { open: false, updatedAt: new Date() } }))
  }

  async get(sku: string): Promise<FlashSaleView> {
    const sale = await this.db.saleQuota.findUnique({ where: { sku } })
    if (!sale) throw new NotFoundException(`no flash sale of ${sku}`)
    return view(sale)
  }

  async openSkus(skus: string[]): Promise<string[]> {
    const sales = await this.db.saleQuota.findMany({ where: { sku: { in: skus }, open: true }, select: { sku: true } })
    return sales.map((s) => s.sku)
  }

  // Lines in SKU order, so two orders for the same SKUs lock the quota rows in the same order.
  // Called last in the order's transaction: the sale's row is the hottest lock in the system and is
  // held from here to the commit.
  async take(tx: SqlClient, orderId: string, lines: { sku: string; quantity: number }[]): Promise<void> {
    for (const { sku, quantity } of [...lines].sort((a, b) => a.sku.localeCompare(b.sku))) {
      const taken = await tx.$executeRaw`
        UPDATE sale_quota SET remaining = remaining - ${quantity}, updated_at = now()
        WHERE sku = ${sku} AND open AND remaining >= ${quantity}`
      if (taken === 0) throw new SoldOut(sku)
      await tx.$executeRaw`
        INSERT INTO sale_claim (order_id, sku, quantity) VALUES (${orderId}::uuid, ${sku}, ${quantity})`
    }
  }

  // Returns what the order took, once; a closed sale gets the units back as well. Returns the SKUs.
  async giveBack(tx: SqlClient, orderId: string): Promise<string[]> {
    const claims = await tx.$queryRaw<{ sku: string; quantity: number }[]>`
      UPDATE sale_claim SET returned_at = now() WHERE order_id = ${orderId}::uuid AND returned_at IS NULL
      RETURNING sku, quantity`
    for (const { sku, quantity } of claims.sort((a, b) => a.sku.localeCompare(b.sku))) {
      await tx.$executeRaw`
        UPDATE sale_quota SET remaining = remaining + ${quantity}, updated_at = now() WHERE sku = ${sku}`
    }
    return claims.map((c) => c.sku)
  }
}

function view(sale: FlashSaleView): FlashSaleView {
  return { sku: sale.sku, units: sale.units, remaining: sale.remaining, open: sale.open }
}
