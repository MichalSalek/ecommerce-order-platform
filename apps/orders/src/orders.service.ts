import { createHash, randomUUID } from 'node:crypto'
import { ConflictException, Inject, Injectable, NotFoundException, UnprocessableEntityException } from '@nestjs/common'
import { createEvent, TOPICS } from '@eop/contracts'
import { appendToOutbox, wakeRelays } from '@eop/outbox'
import { currentTraceparent, metrics } from '@eop/telemetry'
import { CONFIG, type OrdersConfig } from './config.js'
import { DB, type Db, LIMITS } from './db.js'
import { FlashSales, SoldOut, soldOutResponse } from './flash-sales.js'
import { Prisma } from './generated/prisma/client.js'
import { SOLD_OUT_HINT, type SoldOutHint } from './sold-out-hint.js'

const MAX_QUANTITY = 10

export interface PlaceOrder {
  customerId: string
  items: { sku: string; quantity: number }[]
}

export interface OrderView {
  id: string
  customerId: string
  status: string
  reason: string | null
  totalCents: number
  items: { sku: string; quantity: number; unitPriceCents: number }[]
  createdAt: string
  updatedAt: string
}

@Injectable()
export class OrdersService {
  constructor(
    @Inject(DB) private readonly db: Db,
    @Inject(CONFIG) private readonly config: OrdersConfig,
    private readonly sales: FlashSales,
    @Inject(SOLD_OUT_HINT) private readonly hint: SoldOutHint,
  ) {}

  // The Idempotency-Key makes a retried POST safe: the same key with the same body returns the
  // order created the first time. The same key with a different body is a client bug and gets 409
  // instead of silently returning an order the client did not ask for.
  async place(key: string, request: PlaceOrder, now = new Date()): Promise<{ order: OrderView; created: boolean }> {
    const items = mergeItems(request.items)
    // Lines of one SKU are merged, so the per-line limit of the event contract applies to the sum.
    const tooMany = items.find((i) => i.quantity > MAX_QUANTITY)
    if (tooMany) throw new UnprocessableEntityException(`at most ${MAX_QUANTITY} of ${tooMany.sku} per order`)
    const requestHash = hashRequest(request.customerId, items)
    const existing = await this.findByKey(request.customerId, key)
    if (existing) return { order: this.sameRequest(existing, requestHash), created: false }

    const products = await this.db.product.findMany({ where: { sku: { in: items.map((i) => i.sku) } } })
    const prices = new Map(products.map((p) => [p.sku, p.priceCents]))
    const unknown = items.find((i) => !prices.has(i.sku))
    if (unknown) throw new UnprocessableEntityException(`unknown sku ${unknown.sku}`)
    const lines = items.map((i) => ({ ...i, unitPriceCents: prices.get(i.sku) ?? 0 }))
    const totalCents = lines.reduce((sum, l) => sum + l.quantity * l.unitPriceCents, 0)
    const onSale = await this.sales.openSkus(items.map((i) => i.sku))
    if (await this.hint.anySoldOut(onSale)) {
      metrics.saleSoldOut.inc({ source: 'hint' })
      throw soldOutResponse(onSale.join(', '))
    }
    const id = randomUUID()

    try {
      await this.db.$transaction(async (tx) => {
        await tx.order.create({
          data: {
            id,
            customerId: request.customerId,
            idempotencyKey: key,
            requestHash,
            status: 'PENDING',
            totalCents,
            expiresAt: new Date(now.getTime() + this.config.ORDER_TIMEOUT_MS),
            traceParent: currentTraceparent() ?? null,
            items: { create: lines },
          },
        })
        const event = createEvent('OrderPlaced@1', 'orders', {
          orderId: id,
          customerId: request.customerId,
          items: lines,
          totalCents,
        })
        await appendToOutbox(tx, TOPICS.orders, [event])
        await this.sales.take(
          tx,
          id,
          items.filter((i) => onSale.includes(i.sku)),
        )
      }, LIMITS)
      wakeRelays()
    } catch (error) {
      if (error instanceof SoldOut) {
        metrics.saleSoldOut.inc({ source: 'database' })
        await this.hint.mark(error.sku)
        throw soldOutResponse(error.sku)
      }
      // Two identical requests raced past the lookup above; the unique index let one through.
      if (error instanceof Prisma.PrismaClientKnownRequestError && error.code === 'P2002') {
        const winner = await this.findByKey(request.customerId, key)
        if (winner) return { order: this.sameRequest(winner, requestHash), created: false }
      }
      throw error
    }
    return { order: await this.get(id), created: true }
  }

  async get(id: string): Promise<OrderView> {
    const order = await this.db.order.findUnique({ where: { id }, include: { items: true } })
    if (!order) throw new NotFoundException(`order ${id} not found`)
    return toView(order)
  }

  private async findByKey(customerId: string, idempotencyKey: string) {
    return this.db.order.findUnique({
      where: { customerId_idempotencyKey: { customerId, idempotencyKey } },
      include: { items: true },
    })
  }

  private sameRequest(order: NonNullable<Awaited<ReturnType<OrdersService['findByKey']>>>, requestHash: string) {
    if (order.requestHash !== requestHash) {
      throw new ConflictException({
        statusCode: 409,
        code: 'idempotency_conflict',
        message: 'Idempotency-Key was already used with a different request',
      })
    }
    return toView(order)
  }
}

function mergeItems(items: PlaceOrder['items']): PlaceOrder['items'] {
  const merged = new Map<string, number>()
  for (const item of items) merged.set(item.sku, (merged.get(item.sku) ?? 0) + item.quantity)
  return [...merged].map(([sku, quantity]) => ({ sku, quantity })).sort((a, b) => a.sku.localeCompare(b.sku))
}

function hashRequest(customerId: string, items: PlaceOrder['items']): string {
  return createHash('sha256').update(JSON.stringify({ customerId, items })).digest('hex')
}

function toView(order: {
  id: string
  customerId: string
  status: string
  reason: string | null
  totalCents: number
  createdAt: Date
  updatedAt: Date
  items: { sku: string; quantity: number; unitPriceCents: number }[]
}): OrderView {
  return {
    id: order.id,
    customerId: order.customerId,
    status: order.status,
    reason: order.reason,
    totalCents: order.totalCents,
    items: order.items.map(({ sku, quantity, unitPriceCents }) => ({ sku, quantity, unitPriceCents })),
    createdAt: order.createdAt.toISOString(),
    updatedAt: order.updatedAt.toISOString(),
  }
}
