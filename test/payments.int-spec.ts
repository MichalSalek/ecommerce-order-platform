import { randomUUID } from 'node:crypto'
import { createEvent, type Envelope, parseEvent } from '@eop/contracts'
import { afterAll, beforeAll, describe, expect, it } from 'vitest'
import { createDb, type Db } from '../apps/payments/src/db.js'
import { Payments } from '../apps/payments/src/payments.js'
import { type ChargeResult, FakePaymentProvider, type PaymentProvider } from '../apps/payments/src/provider.js'
import { PaymentWorker } from '../apps/payments/src/worker.js'
import { eventually, startPostgres, type TestPostgres } from './support/containers.js'

// A provider the test drives by hand: each charge waits until the test lets it through, and the
// next call can be made to fail as if the connection dropped. Idempotent per key, like the fake
// used by the services.
class GatedProvider implements PaymentProvider {
  readonly charges = new Map<string, ChargeResult>()
  readonly refunds: string[] = []
  chargeCalls = 0
  failNext = false
  private gate: Promise<void> = Promise.resolve()
  private open: () => void = () => {}

  hold(): void {
    this.gate = new Promise((resolve) => (this.open = resolve))
  }

  release(): void {
    this.open()
  }

  async charge(key: string, customerId: string): Promise<ChargeResult> {
    this.chargeCalls++
    await this.gate
    if (this.failNext) {
      this.failNext = false
      throw new Error('connection to the provider dropped')
    }
    const existing = this.charges.get(key)
    if (existing) return existing
    const result: ChargeResult = {
      status: customerId.startsWith('declined') ? 'declined' : 'succeeded',
      paymentId: randomUUID(),
    }
    this.charges.set(key, result)
    return result
  }

  async refund(paymentId: string): Promise<void> {
    if (this.failNext) {
      this.failNext = false
      throw new Error('connection to the provider dropped')
    }
    if (!this.refunds.includes(paymentId)) this.refunds.push(paymentId)
  }
}

// Handlers get what the consumer parses off the wire, so the test sends events the same way.
const reserved = (orderId: string, customerId = 'cust-1') =>
  parseEvent(JSON.stringify(createEvent('InventoryReserved@1', 'inventory', { orderId, customerId, totalCents: 4200 })))
const cancelled = (orderId: string) =>
  parseEvent(JSON.stringify(createEvent('OrderCancelled@1', 'orders', { orderId, reason: 'payment_timeout' })))
const tick = () => new Promise((resolve) => setTimeout(resolve, 100))

describe('payments between a charge and a cancellation', () => {
  let pg: TestPostgres
  let db: Db

  beforeAll(async () => {
    pg = await startPostgres()
    db = createDb(pg.url('payments'))
  })

  afterAll(async () => {
    await db?.$disconnect()
    await pg?.container.stop()
  })

  const setup = () => {
    const provider = new GatedProvider()
    const payments = new Payments(db, provider)
    // One round of the worker, with no pause before a retry.
    const work = async () => {
      await Promise.allSettled((await payments.claim(100, 30_000)).map((row) => payments.settle(row, 0)))
    }
    return { provider, payments, work }
  }
  const status = async (orderId: string) => (await db.payment.findUnique({ where: { orderId } }))?.status
  const published = async (orderId: string) =>
    (await db.outboxEvent.findMany({ orderBy: { seq: 'asc' } }))
      .map((row) => row.payload as unknown as Envelope)
      .filter((event) => event.key === orderId)
      .map((event) => `${event.type}@${event.version}`)

  it('refunds a charge that a cancellation overtook while the provider was still answering', async () => {
    const { provider, payments, work } = setup()
    const orderId = randomUUID()
    await payments.handle(reserved(orderId))
    expect(await status(orderId)).toBe('CHARGING')
    expect(provider.chargeCalls).toBe(0)

    provider.hold()
    const working = work()
    await tick()
    // The cancellation does not wait for the charge: it records the request and is done.
    await payments.handle(cancelled(orderId))
    expect(await status(orderId)).toBe('CHARGING')

    provider.release()
    await working
    expect(await status(orderId)).toBe('REFUNDED')
    expect(provider.refunds).toEqual([provider.charges.get(orderId)?.paymentId])
    expect(await published(orderId)).toEqual(['PaymentSucceeded@1', 'PaymentRefunded@1'])
  })

  it('charges nothing when the cancellation comes before the reservation', async () => {
    const { provider, payments, work } = setup()
    const orderId = randomUUID()
    await payments.handle(cancelled(orderId))
    await payments.handle(reserved(orderId))
    await work()
    expect(await status(orderId)).toBe('SKIPPED')
    expect(provider.chargeCalls).toBe(0)
    expect(await published(orderId)).toEqual([])
  })

  it('charges nothing when the cancellation comes before a worker took the payment', async () => {
    const { provider, payments, work } = setup()
    const orderId = randomUUID()
    await payments.handle(reserved(orderId))
    await payments.handle(cancelled(orderId))
    expect(await status(orderId)).toBe('SKIPPED')
    await work()
    expect(provider.chargeCalls).toBe(0)
    expect(await published(orderId)).toEqual([])
  })

  it('refunds a finished charge when the cancellation comes after it', async () => {
    const { provider, payments, work } = setup()
    const orderId = randomUUID()
    await payments.handle(reserved(orderId))
    await work()
    expect(await status(orderId)).toBe('SUCCEEDED')
    await payments.handle(cancelled(orderId))
    expect(await status(orderId)).toBe('REFUNDING')
    await work()
    expect(await status(orderId)).toBe('REFUNDED')
    expect(provider.refunds).toHaveLength(1)
  })

  it('repeats a failed provider call later and charges once; a redelivered message changes nothing', async () => {
    const { provider, payments, work } = setup()
    const orderId = randomUUID()
    const event = reserved(orderId)
    await payments.handle(event)
    provider.failNext = true
    await work()
    expect(await status(orderId)).toBe('CHARGING')

    await payments.handle(event)
    await work()
    await work()
    expect(await status(orderId)).toBe('SUCCEEDED')
    expect(provider.chargeCalls).toBe(2)
    expect(provider.charges.size).toBe(1)
    expect(await published(orderId)).toEqual(['PaymentSucceeded@1'])
  })

  it('takes over a row whose worker died mid-call once its lease runs out', async () => {
    const { provider, payments } = setup()
    const orderId = randomUUID()
    await payments.handle(reserved(orderId))
    // The first worker takes the row for half a second and never reports back.
    const [taken] = (await payments.claim(100, 500)).filter((row) => row.order_id === orderId)
    expect(taken?.status).toBe('CHARGING')
    expect((await payments.claim(100, 30_000)).filter((row) => row.order_id === orderId)).toEqual([])

    const worker = new PaymentWorker(payments, { pollMs: 50, concurrency: 4, leaseMs: 30_000, retryMs: 0 })
    worker.start()
    try {
      await eventually(
        () => status(orderId),
        (value) => value === 'SUCCEEDED',
        10_000,
      )
    } finally {
      await worker.stop()
    }
    expect(provider.chargeCalls).toBe(1)
  })

  it('records a declined card once and does not refund it', async () => {
    const { provider, payments, work } = setup()
    const orderId = randomUUID()
    await payments.handle(reserved(orderId, 'declined-card'))
    await work()
    await payments.handle(cancelled(orderId))
    await work()
    expect(await status(orderId)).toBe('FAILED')
    expect(provider.refunds).toEqual([])
    expect(await published(orderId)).toEqual(['PaymentFailed@1'])
  })

  it('gets the first answer back from the fake provider for a repeated charge, from any instance', async () => {
    const orderId = randomUUID()
    const first = await new FakePaymentProvider(db).charge(orderId, 'cust-1', 1000)
    const second = await new FakePaymentProvider(db).charge(orderId, 'cust-1', 1000)
    expect(second).toEqual(first)
    expect(first.status).toBe('succeeded')
    await expect(new FakePaymentProvider(db).charge(orderId, 'cust-1', 999)).rejects.toThrow('another amount')
    expect((await new FakePaymentProvider(db).charge(randomUUID(), 'declined-card', 1000)).status).toBe('declined')
  })
})
