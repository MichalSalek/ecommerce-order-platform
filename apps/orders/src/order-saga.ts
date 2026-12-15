import { Inject, Injectable } from '@nestjs/common'
import { type AnyEnvelope, createEvent, TOPICS } from '@eop/contracts'
import { claimInbox, type SqlClient } from '@eop/messaging'
import { appendToOutbox } from '@eop/outbox'
import { contextOf, inSpan, metrics } from '@eop/telemetry'
import { DB, type Db, inTransaction } from './db.js'
import { FlashSales } from './flash-sales.js'
import { decide, type OrderStatus, type SagaInput } from './saga.js'
import { SOLD_OUT_HINT, type SoldOutHint } from './sold-out-hint.js'

export const SAGA_CONSUMER = 'orders-saga'

interface Applied {
  to: OrderStatus
  reason: string | null
  createdAt: Date
}

@Injectable()
export class OrderSaga {
  constructor(
    @Inject(DB) private readonly db: Db,
    private readonly sales: FlashSales,
    @Inject(SOLD_OUT_HINT) private readonly hint: SoldOutHint,
  ) {}

  async handle(event: AnyEnvelope): Promise<void> {
    const input = inputOf(event)
    // Stock that was not sold gives its flash-sale units back: rejected by inventory, or reserved
    // and then released after a cancellation. Each order gets exactly one of the two.
    const unsold = event.name === 'InventoryRejected@1' || event.name === 'InventoryReleased@1'
    if (!input && !unsold) return
    const result = await inTransaction(this.db)(async (tx) => {
      if (!(await claimInbox(tx, SAGA_CONSUMER, event.id))) return null
      const returned = unsold ? await this.sales.giveBack(tx, event.payload.orderId) : []
      const applied = input ? await this.apply(tx, event.payload.orderId, input) : null
      return { applied, returned }
    })
    if (result?.applied) countFinished(result.applied)
    if (result?.returned.length) await this.hint.clear(result.returned)
  }

  // The row lock serialises the consumer and the timeout job on one order: whichever comes first
  // wins, and the other sees the new state and does nothing.
  async apply(tx: SqlClient, orderId: string, input: SagaInput): Promise<Applied | null> {
    const [order] = await tx.$queryRaw<{ status: OrderStatus; created_at: Date }[]>`
      SELECT status, created_at FROM orders WHERE id = ${orderId}::uuid FOR UPDATE`
    if (!order) throw new Error(`event for unknown order ${orderId}`)
    const transition = decide(order.status, input)
    if (!transition) return null
    const reason = 'reason' in transition ? transition.reason : null
    await tx.$executeRaw`
      UPDATE orders SET status = ${transition.to}::"OrderStatus", reason = COALESCE(${reason}, reason), updated_at = now()
      WHERE id = ${orderId}::uuid`
    if (transition.to === 'CONFIRMED') {
      await appendToOutbox(tx, TOPICS.orders, [createEvent(transition.emit, 'orders', { orderId })])
    } else if (transition.to === 'CANCELLED') {
      await appendToOutbox(tx, TOPICS.orders, [
        createEvent(transition.emit, 'orders', { orderId, reason: transition.reason }),
      ])
    }
    return { to: transition.to, reason, createdAt: order.created_at }
  }

  // Runs every second on every instance. SKIP LOCKED lets several instances share the work
  // without waiting on each other's rows.
  // Each cancellation continues the trace of its order's request.
  async cancelExpired(limit = 100): Promise<number> {
    const applied = await inTransaction(this.db)(async (tx) => {
      const expired = await tx.$queryRaw<{ id: string; trace_parent: string | null }[]>`
        SELECT id, trace_parent FROM orders WHERE status IN ('PENDING', 'RESERVED') AND expires_at < now()
        ORDER BY expires_at LIMIT ${limit} FOR UPDATE SKIP LOCKED`
      const done: Applied[] = []
      for (const { id, trace_parent } of expired) {
        const result = await inSpan(
          'order timeout',
          { parent: contextOf(trace_parent), attributes: { 'eop.order.id': id } },
          () => this.apply(tx, id, { kind: 'Timeout' }),
        )
        if (result) done.push(result)
      }
      return done
    })
    for (const result of applied) countFinished(result)
    return applied.length
  }
}

// Counted after the commit, so a rolled-back transaction that the consumer retries counts once.
function countFinished(applied: Applied): void {
  if (applied.to === 'RESERVED') return
  metrics.ordersFinished.inc({ status: applied.to, reason: applied.reason ?? '' })
  metrics.sagaDuration.observe({ status: applied.to }, (Date.now() - applied.createdAt.getTime()) / 1000)
}

function inputOf(event: AnyEnvelope): SagaInput | null {
  switch (event.name) {
    case 'InventoryReserved@1':
      return { kind: 'InventoryReserved' }
    case 'InventoryRejected@1':
      return { kind: 'InventoryRejected', reason: event.payload.reason }
    case 'PaymentSucceeded@1':
      return { kind: 'PaymentSucceeded' }
    case 'PaymentFailed@1':
      return { kind: 'PaymentFailed' }
    default:
      return null
  }
}
