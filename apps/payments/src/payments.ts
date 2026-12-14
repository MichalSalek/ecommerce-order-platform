import { Inject, Injectable } from '@nestjs/common'
import { type AnyEnvelope, createEvent, TOPICS } from '@eop/contracts'
import { type SqlClient } from '@eop/messaging'
import { appendToOutbox } from '@eop/outbox'
import { DB, type Db, inTransaction } from './db.js'
import { PAYMENT_PROVIDER, type PaymentProvider } from './provider.js'

export const PAYMENTS_CONSUMER = 'payments'

type Status = 'CHARGING' | 'SUCCEEDED' | 'FAILED' | 'REFUNDING' | 'REFUNDED' | 'SKIPPED'

interface PaymentRow {
  status: Status
  payment_id: string | null
  amount_cents: number
  cancel_requested: boolean
}

type Next = { do: 'done' } | { do: 'charge' } | { do: 'refund'; paymentId: string }

// One row per order, driven by two events that travel on different topics and can arrive in
// either order: the reservation (charge) and the cancellation (compensate). Both take the same
// per-order lock, but only for short database steps: the provider is never called inside a
// transaction, so a slow charge cannot outlive the lock and race a cancellation.
//
//   reservation, no row          -> CHARGING, charge outside the lock, then SUCCEEDED or FAILED
//   cancellation, no row         -> SKIPPED; a later reservation charges nothing
//   cancellation while CHARGING  -> cancel_requested; the charge, once it succeeds, is refunded
//   cancellation after SUCCEEDED -> REFUNDING, refund outside the lock, then REFUNDED
//
// A message is marked handled in the inbox only when its work is complete. A crash in the middle
// leaves the row in CHARGING or REFUNDING and the message unclaimed, so its redelivery resumes
// the step; the provider is idempotent per order, so a repeated call charges or refunds once.
@Injectable()
export class Payments {
  constructor(
    @Inject(DB) private readonly db: Db,
    @Inject(PAYMENT_PROVIDER) private readonly provider: PaymentProvider,
  ) {}

  async handle(event: AnyEnvelope): Promise<void> {
    if (event.name === 'InventoryReserved@1') {
      const { orderId, customerId, totalCents } = event.payload
      const next = await this.locked(event.id, orderId, async (tx, row) => {
        if (!row) {
          await tx.$executeRaw`
            INSERT INTO payment (order_id, status, amount_cents) VALUES (${orderId}::uuid, 'CHARGING', ${totalCents})`
          return { do: 'charge' }
        }
        return resume(row)
      })
      if (next.do === 'charge') {
        const result = await this.provider.charge(orderId, customerId, totalCents)
        const after = await this.locked(event.id, orderId, async (tx, row) => {
          if (row?.status !== 'CHARGING') return row ? resume(row) : { do: 'done' }
          if (result.status === 'declined') {
            await tx.$executeRaw`
              UPDATE payment SET status = 'FAILED', updated_at = now() WHERE order_id = ${orderId}::uuid`
            await appendToOutbox(tx, TOPICS.payments, [
              createEvent('PaymentFailed@1', 'payments', { orderId, reason: 'declined' }),
            ])
            return { do: 'done' }
          }
          const status = row.cancel_requested ? 'REFUNDING' : 'SUCCEEDED'
          await tx.$executeRaw`
            UPDATE payment SET status = ${status}::"PaymentStatus", payment_id = ${result.paymentId}::uuid,
              updated_at = now()
            WHERE order_id = ${orderId}::uuid`
          await appendToOutbox(tx, TOPICS.payments, [
            createEvent('PaymentSucceeded@1', 'payments', {
              orderId,
              paymentId: result.paymentId,
              amountCents: row.amount_cents,
            }),
          ])
          return row.cancel_requested ? { do: 'refund', paymentId: result.paymentId } : { do: 'done' }
        })
        if (after.do === 'refund') await this.refund(event.id, orderId, after.paymentId)
      } else if (next.do === 'refund') {
        await this.refund(event.id, orderId, next.paymentId)
      }
    } else if (event.name === 'OrderCancelled@1') {
      const { orderId } = event.payload
      const next = await this.locked(event.id, orderId, async (tx, row) => {
        if (!row) {
          await tx.$executeRaw`
            INSERT INTO payment (order_id, status, amount_cents) VALUES (${orderId}::uuid, 'SKIPPED', 0)`
          return { do: 'done' }
        }
        if (row.status === 'CHARGING') {
          await tx.$executeRaw`
            UPDATE payment SET cancel_requested = true, updated_at = now() WHERE order_id = ${orderId}::uuid`
          return { do: 'done' }
        }
        if (row.status === 'SUCCEEDED' && row.payment_id) {
          await tx.$executeRaw`
            UPDATE payment SET status = 'REFUNDING', updated_at = now() WHERE order_id = ${orderId}::uuid`
          return { do: 'refund', paymentId: row.payment_id }
        }
        return resume(row)
      })
      if (next.do === 'refund') await this.refund(event.id, orderId, next.paymentId)
    }
  }

  private async refund(messageId: string, orderId: string, paymentId: string): Promise<void> {
    await this.provider.refund(paymentId)
    await this.locked(messageId, orderId, async (tx, row) => {
      if (row?.status !== 'REFUNDING') return { do: 'done' }
      await tx.$executeRaw`
        UPDATE payment SET status = 'REFUNDED', updated_at = now() WHERE order_id = ${orderId}::uuid`
      await appendToOutbox(tx, TOPICS.payments, [
        createEvent('PaymentRefunded@1', 'payments', { orderId, paymentId, amountCents: row.amount_cents }),
      ])
      return { do: 'done' }
    })
  }

  // Runs one short step under the per-order lock. A step that finishes the message's work claims
  // it in the inbox in the same transaction; a message already claimed changes nothing.
  private async locked(
    messageId: string,
    orderId: string,
    step: (tx: SqlClient, row: PaymentRow | undefined) => Promise<Next>,
  ): Promise<Next> {
    return inTransaction(this.db)(async (tx) => {
      await tx.$executeRaw`SELECT pg_advisory_xact_lock(hashtext(${orderId}))`
      const [handled] = await tx.$queryRaw<{ found: number }[]>`
        SELECT 1 AS found FROM inbox_message WHERE consumer = ${PAYMENTS_CONSUMER} AND message_id = ${messageId}::uuid`
      if (handled) return { do: 'done' }
      const [row] = await tx.$queryRaw<PaymentRow[]>`
        SELECT status, payment_id, amount_cents, cancel_requested FROM payment WHERE order_id = ${orderId}::uuid`
      const next = await step(tx, row)
      if (next.do === 'done') {
        await tx.$executeRaw`
          INSERT INTO inbox_message (consumer, message_id) VALUES (${PAYMENTS_CONSUMER}, ${messageId}::uuid)
          ON CONFLICT DO NOTHING`
      }
      return next
    })
  }
}

// Picks up a step that a crashed or concurrent handler left unfinished.
function resume(row: PaymentRow): Next {
  if (row.status === 'CHARGING') return { do: 'charge' }
  if (row.status === 'REFUNDING' && row.payment_id) return { do: 'refund', paymentId: row.payment_id }
  return { do: 'done' }
}
