import { randomUUID } from 'node:crypto'
import type { INestApplication } from '@nestjs/common'
import { createKafka } from '@eop/messaging'
import { afterAll, beforeAll, describe, expect, it } from 'vitest'
import { createApp as createInventory } from '../apps/inventory/src/main.js'
import { loadConfig as inventoryConfig } from '../apps/inventory/src/config.js'
import { createApp as createOrders } from '../apps/orders/src/main.js'
import { loadConfig as ordersConfig } from '../apps/orders/src/config.js'
import { createApp as createPayments } from '../apps/payments/src/main.js'
import { loadConfig as paymentsConfig } from '../apps/payments/src/config.js'
import { eventually, startKafka, startPostgres, type TestKafka, type TestPostgres } from './support/containers.js'

const ORDER_TIMEOUT_MS = 6_000

describe('order saga across three services', () => {
  let pg: TestPostgres
  let kafka: TestKafka
  const apps: INestApplication[] = []
  let orders = ''
  let inventory = ''
  let payments = ''

  beforeAll(async () => {
    ;[pg, kafka] = await Promise.all([startPostgres(), startKafka()])
    const KAFKA_BROKERS = kafka.brokers.join(',')
    const started = await Promise.all([
      createOrders(
        ordersConfig({ DATABASE_URL: pg.url('orders'), KAFKA_BROKERS, ORDER_TIMEOUT_MS: String(ORDER_TIMEOUT_MS) }),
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
    await Promise.all([pg?.container.stop(), kafka?.container.stop()])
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
