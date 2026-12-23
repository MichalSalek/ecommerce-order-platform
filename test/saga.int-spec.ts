import { randomBytes, randomUUID } from 'node:crypto'
import type { INestApplication } from '@nestjs/common'
import postgres from 'pg'
import { createKafka } from '@eop/messaging'
import { startTracing } from '@eop/telemetry'
import { InMemorySpanExporter, SimpleSpanProcessor } from '@opentelemetry/sdk-trace'
import { afterAll, beforeAll, describe, expect, it } from 'vitest'
import { createApp as createInventory } from '../apps/inventory/src/main.js'
import { loadConfig as inventoryConfig } from '../apps/inventory/src/config.js'
import { createApp as createOrders } from '../apps/orders/src/main.js'
import { loadConfig as ordersConfig } from '../apps/orders/src/config.js'
import { createApp as createPayments } from '../apps/payments/src/main.js'
import { loadConfig as paymentsConfig } from '../apps/payments/src/config.js'
import {
  eventually,
  startKafka,
  startPostgres,
  startRedis,
  type TestKafka,
  type TestPostgres,
  type TestRedis,
} from './support/containers.js'

const ORDER_TIMEOUT_MS = 6_000

// The three services run in this process and share one tracer provider, which keeps every span.
const spans = new InMemorySpanExporter()
const stopTracing = startTracing('saga-test', [new SimpleSpanProcessor({ exporter: spans })])

describe('order saga across three services', () => {
  let pg: TestPostgres
  let kafka: TestKafka
  let redis: TestRedis
  const apps: INestApplication[] = []
  let orders = ''
  let inventory = ''
  let payments = ''

  beforeAll(async () => {
    ;[pg, kafka, redis] = await Promise.all([startPostgres(), startKafka(), startRedis()])
    const KAFKA_BROKERS = kafka.brokers.join(',')
    const started = await Promise.all([
      createOrders(
        ordersConfig({
          DATABASE_URL: pg.url('orders'),
          KAFKA_BROKERS,
          ORDER_TIMEOUT_MS: String(ORDER_TIMEOUT_MS),
          REDIS_URL: redis.url,
          REDIS_PASSWORD: redis.password,
        }),
      ),
      createInventory(inventoryConfig({ DATABASE_URL: pg.url('inventory'), KAFKA_BROKERS })),
      createPayments(
        paymentsConfig({
          DATABASE_URL: pg.url('payments'),
          KAFKA_BROKERS,
          PAYMENT_LATENCY_MS: '0',
          PAYMENT_SLOW_MS: '9000',
        }),
      ),
    ])
    for (const app of started) {
      await app.listen(0, '127.0.0.1')
      apps.push(app)
    }
    const urls = await Promise.all(apps.map((app) => app.getUrl()))
    ;[orders, inventory, payments] = urls as [string, string, string]
    await waitForStableGroups(KAFKA_BROKERS.split(','))
  })

  afterAll(async () => {
    for (const app of apps) await app.close()
    await stopTracing()
    await Promise.all([pg?.container.stop(), kafka?.container.stop(), redis?.container.stop()])
  })

  const place = async (customerId: string, items: { sku: string; quantity: number }[], key = randomUUID()) => {
    const response = await fetch(`${orders}/orders`, {
      method: 'POST',
      headers: { 'content-type': 'application/json', 'idempotency-key': key },
      body: JSON.stringify({ customerId, items }),
    })
    return {
      status: response.status,
      body: (await response.json()) as { id: string; status: string; reason: string | null },
    }
  }
  const order = (id: string) =>
    fetch(`${orders}/orders/${id}`).then((r) => r.json() as Promise<{ status: string; reason: string | null }>)
  const settled = (id: string, timeoutMs = 20_000) =>
    eventually(
      () => order(id),
      (o) => ['CONFIRMED', 'REJECTED', 'CANCELLED'].includes(o.status),
      timeoutMs,
    )
  const stock = (sku: string) =>
    fetch(`${inventory}/stock/${sku}`).then((r) => r.json() as Promise<{ available: number }>)
  const setStock = (sku: string, available: number) =>
    fetch(`${inventory}/stock/${sku}`, {
      method: 'PUT',
      headers: { 'content-type': 'application/json' },
      body: JSON.stringify({ available }),
    })
  const payment = (id: string) =>
    fetch(`${payments}/payments/${id}`).then((r) => r.json() as Promise<{ status: string }>)

  it('confirms an order that has stock and a working card', async () => {
    const before = (await stock('mugs')).available
    const { status, body } = await place('cust-happy', [{ sku: 'mugs', quantity: 2 }])
    expect(status).toBe(201)
    expect(await settled(body.id)).toMatchObject({ status: 'CONFIRMED' })
    expect((await stock('mugs')).available).toBe(before - 2)
    expect((await payment(body.id)).status).toBe('SUCCEEDED')
  })

  it('follows an order through the three services in one trace and counts it', async () => {
    const traceId = randomBytes(16).toString('hex')
    const response = await fetch(`${orders}/orders`, {
      method: 'POST',
      headers: {
        'content-type': 'application/json',
        'idempotency-key': randomUUID(),
        traceparent: `00-${traceId}-${randomBytes(8).toString('hex')}-01`,
      },
      body: JSON.stringify({ customerId: 'cust-traced', items: [{ sku: 'mugs', quantity: 1 }] }),
    })
    expect(response.headers.get('x-trace-id')).toBe(traceId)
    const { id } = (await response.json()) as { id: string }
    expect(await settled(id)).toMatchObject({ status: 'CONFIRMED' })
    // The order's request, its event in every outbox, every consumer group and the payment
    // worker all hang in one trace, with the database calls under them.
    const traced = await eventually(
      async () => spans.getFinishedSpans().filter((span) => span.spanContext().traceId === traceId),
      (found) => found.some((span) => span.name === 'process payments.events.v1'),
      10_000,
    )
    const names = new Set(traced.map((span) => span.name))
    for (const name of [
      'POST /orders',
      'send orders.events.v1',
      'process orders.events.v1',
      'send inventory.events.v1',
      'process inventory.events.v1',
      'charge payment',
      'send payments.events.v1',
      'process payments.events.v1',
      'prisma:client:db_query',
    ]) {
      expect(names).toContain(name)
    }
    const groups = traced.map((span) => span.attributes['messaging.consumer.group.name']).filter(Boolean)
    expect(new Set(groups)).toEqual(new Set(['orders', 'inventory', 'payments']))

    const metrics = await (await fetch(`${orders}/metrics`)).text()
    const series = (name: string, labels: Record<string, string>) =>
      metrics
        .split('\n')
        .some(
          (line) =>
            line.startsWith(`${name}{`) && Object.entries(labels).every(([k, v]) => line.includes(`${k}="${v}"`)),
        )
    expect(series('http_server_request_duration_seconds_count', { route: '/orders', status_code: '201' })).toBe(true)
    expect(series('eop_orders_finished_total', { status: 'CONFIRMED' })).toBe(true)
    expect(series('eop_saga_duration_seconds_count', { status: 'CONFIRMED' })).toBe(true)
    expect(series('eop_messages_total', { event: 'InventoryReserved@1', outcome: 'ok' })).toBe(true)
    expect(series('eop_outbox_published_total', { topic: 'orders.events.v1' })).toBe(true)
    expect(series('eop_payment_provider_duration_seconds_count', { operation: 'charge', outcome: 'ok' })).toBe(true)
    expect(metrics).toContain('eop_outbox_pending_events ')
  })

  it('returns the first order for a retried request with the same Idempotency-Key', async () => {
    const key = randomUUID()
    const first = await place('cust-retry', [{ sku: 'carafe', quantity: 1 }], key)
    const second = await place('cust-retry', [{ sku: 'carafe', quantity: 1 }], key)
    expect(second.status).toBe(200)
    expect(second.body.id).toBe(first.body.id)
    const conflict = await place('cust-retry', [{ sku: 'carafe', quantity: 2 }], key)
    expect(conflict.status).toBe(409)
  })

  it('rejects lines of one SKU that add up to more than the per-line limit', async () => {
    const { status } = await place('cust-split', [
      { sku: 'mugs', quantity: 6 },
      { sku: 'mugs', quantity: 6 },
    ])
    expect(status).toBe(422)
  })

  it('creates one order when the same request arrives several times at once', async () => {
    const key = randomUUID()
    const responses = await Promise.all(
      Array.from({ length: 8 }, () => place('cust-double-click', [{ sku: 'mugs', quantity: 1 }], key)),
    )
    expect(new Set(responses.map((r) => r.body.id)).size).toBe(1)
    expect(responses.filter((r) => r.status === 201)).toHaveLength(1)
    expect(responses.filter((r) => r.status === 200)).toHaveLength(7)
  })

  it('rejects an order without stock and charges nothing', async () => {
    await setStock('kitchen-timer', 1)
    const { body } = await place('cust-late', [{ sku: 'kitchen-timer', quantity: 2 }])
    expect(await settled(body.id)).toMatchObject({ status: 'REJECTED', reason: 'out_of_stock' })
    expect((await stock('kitchen-timer')).available).toBe(1)
    // No reservation, so payments never hears of the order.
    expect((await fetch(`${payments}/payments/${body.id}`)).status).toBe(404)
  })

  it('cancels on a declined card and gives the stock back', async () => {
    const before = (await stock('carafe')).available
    const { body } = await place('declined-card', [{ sku: 'carafe', quantity: 3 }])
    expect(await settled(body.id)).toMatchObject({ status: 'CANCELLED', reason: 'payment_failed' })
    await eventually(
      () => stock('carafe'),
      (s) => s.available === before,
    )
    expect((await payment(body.id)).status).toBe('FAILED')
  })

  it('cancels a reservation whose payment outlives the timeout, then refunds the late charge', async () => {
    const before = (await stock('walnut-board')).available
    const { body } = await place('slow-bank', [{ sku: 'walnut-board', quantity: 1 }])
    expect(await settled(body.id)).toMatchObject({ status: 'CANCELLED', reason: 'payment_timeout' })
    await eventually(
      () => stock('walnut-board'),
      (s) => s.available === before,
    )
    // The reservation reached payments first, so the charge was already in flight when the order
    // timed out: it finishes and is refunded.
    await eventually(
      () => payment(body.id),
      (p) => p.status === 'REFUNDED',
      30_000,
    )
    expect((await order(body.id)).status).toBe('CANCELLED')
  })

  const openSale = (sku: string, units: number) =>
    fetch(`${orders}/flash-sales/${sku}`, {
      method: 'PUT',
      headers: { 'content-type': 'application/json' },
      body: JSON.stringify({ units }),
    }).then((r) => r.json() as Promise<{ remaining: number }>)
  const sale = (sku: string) =>
    fetch(`${orders}/flash-sales/${sku}`).then((r) => r.json() as Promise<{ remaining: number }>)
  const placeRaw = (customerId: string, sku: string, key = randomUUID()) =>
    fetch(`${orders}/orders`, {
      method: 'POST',
      headers: { 'content-type': 'application/json', 'idempotency-key': key },
      body: JSON.stringify({ customerId, items: [{ sku, quantity: 1 }] }),
    }).then(async (r) => ({ status: r.status, body: (await r.json()) as { id?: string; code?: string } }))
  const ordersOf = async (sku: string) => {
    const db = new postgres.Client({ connectionString: pg.url('orders') })
    await db.connect()
    try {
      const { rows } = await db.query<{ n: string }>('SELECT count(*) AS n FROM order_item WHERE sku = $1', [sku])
      return Number(rows[0]!.n)
    } finally {
      await db.end()
    }
  }
  it('sells exactly the units of a flash sale to 500 concurrent buyers and writes no order for the rest', async () => {
    await setStock('brass-lamp', 1000)
    await openSale('brass-lamp', 100)
    const results = await Promise.all(Array.from({ length: 500 }, (_, n) => placeRaw(`crowd-${n}`, 'brass-lamp')))
    const accepted = results.filter((r) => r.status === 201)
    const refused = results.filter((r) => r.status === 409)
    expect(accepted).toHaveLength(100)
    expect(results.filter((r) => r.status !== 409 && r.status !== 201)).toEqual([])
    expect(refused).toHaveLength(400)
    expect(refused.every((r) => r.body.code === 'sold_out')).toBe(true)
    expect(await ordersOf('brass-lamp')).toBe(100)
    expect((await sale('brass-lamp')).remaining).toBe(0)
  })

  it('gives the unit back when the card is declined, and only once', async () => {
    await setStock('lantern-lamp', 10)
    await openSale('lantern-lamp', 1)
    const declined = await placeRaw('declined-card', 'lantern-lamp')
    expect(declined.status).toBe(201)
    expect((await placeRaw('too-late', 'lantern-lamp')).body.code).toBe('sold_out')
    expect(await settled(declined.body.id!)).toMatchObject({ status: 'CANCELLED' })
    await eventually(
      () => sale('lantern-lamp'),
      (s) => s.remaining === 1,
    )
    const next = await placeRaw('next-buyer', 'lantern-lamp')
    expect(next.status).toBe(201)
    expect(await settled(next.body.id!)).toMatchObject({ status: 'CONFIRMED' })
    expect((await sale('lantern-lamp')).remaining).toBe(0)
  })

  it('answers a retried request with its order even after the sale sold out, without taking a second unit', async () => {
    await setStock('linen-cushion', 10)
    await openSale('linen-cushion', 1)
    const key = randomUUID()
    const first = await placeRaw('cust-retry-sale', 'linen-cushion', key)
    expect(first.status).toBe(201)
    const again = await placeRaw('cust-retry-sale', 'linen-cushion', key)
    expect(again).toMatchObject({ status: 200, body: { id: first.body.id } })
    expect(await ordersOf('linen-cushion')).toBe(1)
  })

  // Last in the file: Redis stays down.
  it('still never sells more than the sale has when Redis is down', async () => {
    await redis.container.stop()
    await setStock('dinner-plates', 100)
    await openSale('dinner-plates', 5)
    const results = await Promise.all(Array.from({ length: 30 }, (_, n) => placeRaw(`no-redis-${n}`, 'dinner-plates')))
    expect(results.filter((r) => r.status === 201)).toHaveLength(5)
    expect(results.filter((r) => r.status === 409)).toHaveLength(25)
    expect(await ordersOf('dinner-plates')).toBe(5)
  })
})

async function waitForStableGroups(brokers: string[]): Promise<void> {
  const admin = createKafka('test-admin', brokers).admin()
  await admin.connect()
  try {
    await eventually(
      async () => (await admin.describeGroups(['orders', 'inventory', 'payments'])).groups,
      (groups) => groups.every((g) => g.state === 3 && g.members.length > 0),
      60_000,
    )
  } finally {
    await admin.disconnect()
  }
}
