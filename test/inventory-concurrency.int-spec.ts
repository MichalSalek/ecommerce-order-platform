import { randomUUID } from 'node:crypto'
import { createEvent } from '@eop/contracts'
import { afterAll, beforeAll, describe, expect, it } from 'vitest'
import { createDb, type Db } from '../apps/inventory/src/db.js'
import { Reservations } from '../apps/inventory/src/reservations.js'
import { startPostgres, type TestPostgres } from './support/containers.js'

const placed = (sku: string, quantity: number) => {
  const orderId = randomUUID()
  return createEvent('OrderPlaced@1', 'orders', {
    orderId,
    customerId: `cust-${orderId.slice(0, 8)}`,
    items: [{ sku, quantity, unitPriceCents: 1000 }],
    totalCents: quantity * 1000,
  })
}

describe('inventory under contention', () => {
  let pg: TestPostgres
  let db: Db
  let reservations: Reservations

  beforeAll(async () => {
    pg = await startPostgres()
    db = createDb(pg.url('inventory'))
    reservations = new Reservations(db)
  })

  afterAll(async () => {
    await db?.$disconnect()
    await pg?.container.stop()
  })

  it('sells exactly the stock when 200 orders race for 10 units', async () => {
    await db.stock.create({ data: { sku: 'flash-item', available: 10 } })
    const results = await Promise.all(Array.from({ length: 200 }, () => reservations.reserve(placed('flash-item', 1))))
    expect(results.filter((r) => r === 'reserved')).toHaveLength(10)
    expect(results.filter((r) => r === 'rejected')).toHaveLength(190)
    expect((await db.stock.findUniqueOrThrow({ where: { sku: 'flash-item' } })).available).toBe(0)
    expect(await db.reservation.count({ where: { status: 'RESERVED' } })).toBe(10)
  })

  it('takes all lines of an order or none', async () => {
    await db.stock.createMany({
      data: [
        { sku: 'line-a', available: 5 },
        { sku: 'line-b', available: 1 },
      ],
    })
    const event = createEvent('OrderPlaced@1', 'orders', {
      orderId: randomUUID(),
      customerId: 'cust-lines',
      items: [
        { sku: 'line-a', quantity: 2, unitPriceCents: 100 },
        { sku: 'line-b', quantity: 2, unitPriceCents: 100 },
      ],
      totalCents: 400,
    })
    expect(await reservations.reserve(event)).toBe('rejected')
    expect((await db.stock.findUniqueOrThrow({ where: { sku: 'line-a' } })).available).toBe(5)
  })

  it('does not deadlock when orders list the same products in opposite order', async () => {
    await db.stock.createMany({
      data: [
        { sku: 'pair-a', available: 1000 },
        { sku: 'pair-b', available: 1000 },
      ],
    })
    const order = (first: string, second: string) =>
      createEvent('OrderPlaced@1', 'orders', {
        orderId: randomUUID(),
        customerId: 'cust-pairs',
        items: [
          { sku: first, quantity: 1, unitPriceCents: 100 },
          { sku: second, quantity: 1, unitPriceCents: 100 },
        ],
        totalCents: 200,
      })
    const events = Array.from({ length: 100 }, (_, i) =>
      i % 2 === 0 ? order('pair-a', 'pair-b') : order('pair-b', 'pair-a'),
    )
    const results = await Promise.all(events.map((event) => reservations.reserve(event)))
    expect(results.every((r) => r === 'reserved')).toBe(true)
    const left = await db.stock.findMany({ where: { sku: { in: ['pair-a', 'pair-b'] } }, orderBy: { sku: 'asc' } })
    expect(left.map((s) => s.available)).toEqual([900, 900])
  })

  it('ignores a redelivered reservation and releases stock only once', async () => {
    await db.stock.create({ data: { sku: 'redelivered', available: 3 } })
    const event = placed('redelivered', 2)
    expect(await reservations.reserve(event)).toBe('reserved')
    expect(await reservations.reserve(event)).toBe('duplicate')
    expect((await db.stock.findUniqueOrThrow({ where: { sku: 'redelivered' } })).available).toBe(1)

    const cancelled = createEvent('OrderCancelled@1', 'orders', {
      orderId: event.payload.orderId,
      reason: 'payment_failed',
    })
    await reservations.handle({ ...cancelled, name: 'OrderCancelled@1' })
    await reservations.handle({ ...cancelled, name: 'OrderCancelled@1' })
    await reservations.release(randomUUID(), event.payload.orderId)
    expect((await db.stock.findUniqueOrThrow({ where: { sku: 'redelivered' } })).available).toBe(3)
  })
})
