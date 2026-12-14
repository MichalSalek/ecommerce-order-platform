import { Inject, Injectable } from '@nestjs/common'
import { type AnyEnvelope, createEvent, TOPICS } from '@eop/contracts'
import { claimInbox, type SqlClient } from '@eop/messaging'
import { appendToOutbox } from '@eop/outbox'
import { DB, type Db, inTransaction } from './db.js'
import { PAYMENT_PROVIDER, type PaymentProvider } from './provider.js'

export const PAYMENTS_CONSUMER = 'payments'

interface PaymentRow {
  status: 'SUCCEEDED' | 'FAILED' | 'REFUNDED' | 'SKIPPED'
  payment_id: string | null
  amount_cents: number
}

// The reservation (inventory topic) and the cancellation (orders topic) of one order travel on
// different topics, so either can be processed first. Both handlers take the same per-order lock
// and look at the payment row: a cancellation that comes first leaves a SKIPPED row and the
// reservation is not charged; one that comes after a charge refunds it.
@Injectable()
export class Payments {
  constructor(
    @Inject(DB) private readonly db: Db,
    @Inject(PAYMENT_PROVIDER) private readonly provider: PaymentProvider,
  ) {}

  async handle(event: AnyEnvelope): Promise<void> {
    if (event.name === 'InventoryReserved@1') {
      const { orderId, customerId, totalCents } = event.payload
      await this.inOrderLock(event.id, orderId, async (tx, existing) => {
        if (existing) return
        // The provider call happens inside the transaction to keep the decision under the lock.
        // If the commit fails afterwards, redelivery repeats the call with the same idempotency
        // key and gets the same answer, so the customer is never charged twice.
        const result = await this.provider.charge(orderId, customerId, totalCents)
        const status = result.status === 'succeeded' ? 'SUCCEEDED' : 'FAILED'
        await tx.$executeRaw`
          INSERT INTO payment (order_id, payment_id, status, amount_cents)
          VALUES (${orderId}::uuid, ${result.paymentId}::uuid, ${status}::"PaymentStatus", ${totalCents})`
        const outcome =
          result.status === 'succeeded'
            ? createEvent('PaymentSucceeded@1', 'payments', {
                orderId,
                paymentId: result.paymentId,
                amountCents: totalCents,
              })
            : createEvent('PaymentFailed@1', 'payments', { orderId, reason: 'declined' })
        await appendToOutbox(tx, TOPICS.payments, [outcome])
      })
    } else if (event.name === 'OrderCancelled@1') {
      const { orderId } = event.payload
      await this.inOrderLock(event.id, orderId, async (tx, existing) => {
        if (!existing) {
          await tx.$executeRaw`
            INSERT INTO payment (order_id, status, amount_cents) VALUES (${orderId}::uuid, 'SKIPPED', 0)`
          return
        }
        if (existing.status !== 'SUCCEEDED' || !existing.payment_id) return
        await this.provider.refund(existing.payment_id)
        await tx.$executeRaw`
          UPDATE payment SET status = 'REFUNDED', updated_at = now() WHERE order_id = ${orderId}::uuid`
        await appendToOutbox(tx, TOPICS.payments, [
          createEvent('PaymentRefunded@1', 'payments', {
            orderId,
            paymentId: existing.payment_id,
            amountCents: existing.amount_cents,
          }),
        ])
      })
    }
  }

  private async inOrderLock(
    messageId: string,
    orderId: string,
    fn: (tx: SqlClient, existing: PaymentRow | undefined) => Promise<void>,
  ): Promise<void> {
    await inTransaction(this.db)(async (tx) => {
      await tx.$executeRaw`SELECT pg_advisory_xact_lock(hashtext(${orderId}))`
      if (!(await claimInbox(tx, PAYMENTS_CONSUMER, messageId))) return
      const [existing] = await tx.$queryRaw<PaymentRow[]>`
        SELECT status, payment_id, amount_cents FROM payment WHERE order_id = ${orderId}::uuid`
      await fn(tx, existing)
    })
  }
}
