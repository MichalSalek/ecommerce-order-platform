import { Inject, Injectable } from '@nestjs/common'
import { type AnyEnvelope, createEvent, TOPICS } from '@eop/contracts'
import { claimInbox, type SqlClient } from '@eop/messaging'
import { appendToOutbox } from '@eop/outbox'
import { DB, type Db, inTransaction } from './db.js'
import { decide, type OrderStatus, type SagaInput } from './saga.js'

export const SAGA_CONSUMER = 'orders-saga'

@Injectable()
export class OrderSaga {
  constructor(@Inject(DB) private readonly db: Db) {}

  async handle(event: AnyEnvelope): Promise<void> {
    const input = inputOf(event)
    if (!input) return
    await inTransaction(this.db)(async (tx) => {
      if (!(await claimInbox(tx, SAGA_CONSUMER, event.id))) return
      await this.apply(tx, event.payload.orderId, input)
    })
  }

  // The row lock serialises the consumer and the timeout job on one order: whichever comes first
  // wins, and the other sees the new state and does nothing.
  async apply(tx: SqlClient, orderId: string, input: SagaInput): Promise<OrderStatus | null> {
    const [order] = await tx.$queryRaw<{ status: OrderStatus }[]>`
      SELECT status FROM orders WHERE id = ${orderId}::uuid FOR UPDATE`
    if (!order) throw new Error(`event for unknown order ${orderId}`)
    const transition = decide(order.status, input)
    if (!transition) return null
    await tx.$executeRaw`
      UPDATE orders SET status = ${transition.to}::"OrderStatus", reason = COALESCE(${transition.reason ?? null}, reason),
        updated_at = now()
      WHERE id = ${orderId}::uuid`
    if (transition.emit === 'OrderConfirmed@1') {
      await appendToOutbox(tx, TOPICS.orders, [createEvent('OrderConfirmed@1', 'orders', { orderId })])
    } else if (transition.emit === 'OrderCancelled@1') {
      const reason = input.kind === 'Timeout' ? 'payment_timeout' : 'payment_failed'
      await appendToOutbox(tx, TOPICS.orders, [createEvent('OrderCancelled@1', 'orders', { orderId, reason })])
    }
    return transition.to
  }

  // Runs every second on every instance. SKIP LOCKED lets several instances share the work
  // without waiting on each other's rows.
  async cancelExpired(limit = 100): Promise<number> {
    return inTransaction(this.db)(async (tx) => {
      const expired = await tx.$queryRaw<{ id: string }[]>`
        SELECT id FROM orders WHERE status IN ('PENDING', 'RESERVED') AND expires_at < now()
        ORDER BY expires_at LIMIT ${limit} FOR UPDATE SKIP LOCKED`
      for (const { id } of expired) await this.apply(tx, id, { kind: 'Timeout' })
      return expired.length
    })
  }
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
