import { Inject, Injectable } from '@nestjs/common'
import { type AnyEnvelope, createEvent, TOPICS } from '@eop/contracts'
import { claimInbox, type SqlClient } from '@eop/messaging'
import { appendToOutbox } from '@eop/outbox'
import { contextOf, currentTraceparent, inSpan, metrics, secondsSince } from '@eop/telemetry'
import { DB, type Db, inTransaction } from './db.js'
import { PAYMENT_PROVIDER, type PaymentProvider } from './provider.js'

export const PAYMENTS_CONSUMER = 'payments'

type Status = 'CHARGING' | 'SUCCEEDED' | 'FAILED' | 'REFUNDING' | 'REFUNDED' | 'SKIPPED'

export interface PaymentRow {
  order_id: string
  status: Status
  payment_id: string | null
  amount_cents: number
  customer_id: string | null
  cancel_requested: boolean
  attempts: number
  trace_parent: string | null
}

const MAX_RETRY_MS = 60_000

// One row per order, driven by two events that travel on different topics and can arrive in
// either order: the reservation (charge) and the cancellation (compensate). The event handlers
// only record what has to happen, in short transactions under a per-order lock. The provider is
// called by a worker (src/worker.ts), never by a Kafka handler: a slow provider would hold up the
// handler's partition and, with this Kafka client, the other partitions of the pod as well.
//
//   reservation, no row          -> CHARGING; the worker charges, then SUCCEEDED or FAILED
//   cancellation, no row         -> SKIPPED; a later reservation charges nothing
//   cancellation, CHARGING, never taken by a worker -> SKIPPED; the provider was never asked
//   cancellation while CHARGING  -> cancel_requested; the charge, once it succeeds, is refunded
//   cancellation after SUCCEEDED -> REFUNDING; the worker refunds, then REFUNDED
//
// A worker takes a row with a lease and writes the outcome under the same per-order lock, only if
// the row still waits for that call. A failed call keeps the row leased until its next attempt; a
// worker that dies mid-call leaves a lease that runs out, and another worker repeats the call. The
// provider is idempotent per order, so a repeated call charges or refunds once.
@Injectable()
export class Payments {
  constructor(
    @Inject(DB) private readonly db: Db,
    @Inject(PAYMENT_PROVIDER) private readonly provider: PaymentProvider,
  ) {}

  async handle(event: AnyEnvelope): Promise<void> {
    if (event.name === 'InventoryReserved@1') {
      const { orderId, customerId, totalCents } = event.payload
      await this.record(event.id, orderId, async (tx, row) => {
        if (!row) {
          await tx.$executeRaw`
            INSERT INTO payment (order_id, status, amount_cents, customer_id, trace_parent)
            VALUES (${orderId}::uuid, 'CHARGING', ${totalCents}, ${customerId}, ${currentTraceparent() ?? null})`
        } else if (row.status === 'CHARGING' && row.customer_id === null) {
          // Started by v0.2, which kept the customer only in the event.
          await tx.$executeRaw`UPDATE payment SET customer_id = ${customerId} WHERE order_id = ${orderId}::uuid`
        }
      })
    } else if (event.name === 'OrderCancelled@1') {
      const { orderId } = event.payload
      await this.record(event.id, orderId, async (tx, row) => {
        if (!row) {
          await tx.$executeRaw`
            INSERT INTO payment (order_id, status, amount_cents) VALUES (${orderId}::uuid, 'SKIPPED', 0)`
        } else if (row.status === 'CHARGING') {
          // No worker has taken the row yet, so the provider has not been asked: nothing to charge.
          // The attempts condition sits in the UPDATE, not in the read above: a worker that takes
          // the row meanwhile wins the row lock, and the cancellation then waits for its outcome.
          const skipped = await tx.$executeRaw`
            UPDATE payment SET status = 'SKIPPED', updated_at = now()
            WHERE order_id = ${orderId}::uuid AND status = 'CHARGING' AND attempts = 0`
          if (skipped === 0) {
            await tx.$executeRaw`
              UPDATE payment SET cancel_requested = true, updated_at = now() WHERE order_id = ${orderId}::uuid`
          }
        } else if (row.status === 'SUCCEEDED') {
          await tx.$executeRaw`
            UPDATE payment SET status = 'REFUNDING', lease_until = NULL, updated_at = now(),
              trace_parent = ${currentTraceparent() ?? null}
            WHERE order_id = ${orderId}::uuid`
        }
      })
    }
  }

  // Takes up to `limit` rows that wait for a provider call and are not leased, oldest due first.
  async claim(limit: number, leaseMs: number): Promise<PaymentRow[]> {
    return this.db.$queryRaw<PaymentRow[]>`
      UPDATE payment SET lease_until = now() + make_interval(secs => ${leaseMs / 1000}), attempts = attempts + 1
      WHERE order_id IN (
        SELECT order_id FROM payment
        WHERE status IN ('CHARGING', 'REFUNDING') AND (lease_until IS NULL OR lease_until < now())
          AND (status = 'REFUNDING' OR customer_id IS NOT NULL)
        ORDER BY lease_until NULLS FIRST, order_id
        LIMIT ${limit}
        FOR UPDATE SKIP LOCKED)
      RETURNING order_id, status, payment_id, amount_cents, customer_id, cancel_requested, attempts, trace_parent`
  }

  // Rows waiting for a provider call and the age of the oldest, for the PaymentsStuck alert. A
  // refund waits since the cancellation (updated_at), a charge since the reservation.
  async measure(): Promise<void> {
    const rows = await this.db.$queryRaw<{ status: string; pending: number; oldest: number }[]>`
      SELECT status::text AS status, count(*)::int AS pending,
        EXTRACT(EPOCH FROM now() - min(CASE WHEN status = 'CHARGING' THEN created_at ELSE updated_at END))::float8 AS oldest
      FROM payment WHERE status IN ('CHARGING', 'REFUNDING') GROUP BY status`
    for (const status of ['CHARGING', 'REFUNDING']) {
      metrics.paymentsPending.set({ status }, rows.find((r) => r.status === status)?.pending ?? 0)
    }
    metrics.paymentsOldest.set(Math.max(0, ...rows.map((r) => r.oldest)))
  }

  // Makes the provider call a claimed row waits for and records the outcome. A failure moves the
  // lease to the next attempt: `retryMs` after the first failure, doubling up to a minute.
  async settle(row: PaymentRow, retryMs = 1_000): Promise<void> {
    try {
      await inSpan(
        row.status === 'CHARGING' ? 'charge payment' : 'refund payment',
        {
          parent: contextOf(row.trace_parent),
          attributes: { 'eop.order.id': row.order_id, 'eop.attempt': row.attempts },
        },
        async () => {
          if (row.status === 'CHARGING') await this.charge(row)
          else if (row.payment_id) await this.refund(row.order_id, row.payment_id)
        },
      )
    } catch (error) {
      const delay = Math.min(retryMs * 2 ** Math.max(row.attempts - 1, 0), MAX_RETRY_MS)
      await this.db.$executeRaw`
        UPDATE payment SET lease_until = now() + make_interval(secs => ${delay / 1000})
        WHERE order_id = ${row.order_id}::uuid AND status IN ('CHARGING', 'REFUNDING')`
      throw error
    }
  }

  private async charge(row: PaymentRow): Promise<void> {
    const orderId = row.order_id
    const result = await timed('charge', () => this.provider.charge(orderId, row.customer_id ?? '', row.amount_cents))
    const refund = await this.locked(orderId, async (tx, current) => {
      if (current?.status !== 'CHARGING') return null
      if (result.status === 'declined') {
        await tx.$executeRaw`
          UPDATE payment SET status = 'FAILED', lease_until = NULL, updated_at = now() WHERE order_id = ${orderId}::uuid`
        await appendToOutbox(tx, TOPICS.payments, [
          createEvent('PaymentFailed@1', 'payments', { orderId, reason: 'declined' }),
        ])
        return null
      }
      if (current.cancel_requested) {
        // The lease stays: this worker refunds right away, and if it fails or the pod dies, the
        // row stays REFUNDING for the next attempt.
        await tx.$executeRaw`
          UPDATE payment SET status = 'REFUNDING', payment_id = ${result.paymentId}::uuid, updated_at = now()
          WHERE order_id = ${orderId}::uuid`
      } else {
        await tx.$executeRaw`
          UPDATE payment SET status = 'SUCCEEDED', payment_id = ${result.paymentId}::uuid, lease_until = NULL,
            updated_at = now()
          WHERE order_id = ${orderId}::uuid`
      }
      await appendToOutbox(tx, TOPICS.payments, [
        createEvent('PaymentSucceeded@1', 'payments', {
          orderId,
          paymentId: result.paymentId,
          amountCents: current.amount_cents,
        }),
      ])
      return current.cancel_requested ? result.paymentId : null
    })
    if (refund) await this.refund(orderId, refund)
  }

  private async refund(orderId: string, paymentId: string): Promise<void> {
    await timed('refund', () => this.provider.refund(paymentId))
    await this.locked(orderId, async (tx, current) => {
      if (current?.status !== 'REFUNDING') return
      await tx.$executeRaw`
        UPDATE payment SET status = 'REFUNDED', lease_until = NULL, updated_at = now() WHERE order_id = ${orderId}::uuid`
      await appendToOutbox(tx, TOPICS.payments, [
        createEvent('PaymentRefunded@1', 'payments', { orderId, paymentId, amountCents: current.amount_cents }),
      ])
    })
  }

  // A handler step: claims the message in the inbox in the same transaction, so a redelivered
  // message changes nothing.
  private record(
    messageId: string,
    orderId: string,
    step: (tx: SqlClient, row: PaymentRow | undefined) => Promise<void>,
  ): Promise<void> {
    return this.locked(orderId, async (tx, row) => {
      if (await claimInbox(tx, PAYMENTS_CONSUMER, messageId)) await step(tx, row)
    })
  }

  private locked<T>(orderId: string, step: (tx: SqlClient, row: PaymentRow | undefined) => Promise<T>): Promise<T> {
    return inTransaction(this.db)(async (tx) => {
      await tx.$executeRaw`SELECT pg_advisory_xact_lock(hashtext(${orderId}))`
      const [row] = await tx.$queryRaw<PaymentRow[]>`
        SELECT order_id, status, payment_id, amount_cents, customer_id, cancel_requested, attempts, trace_parent
        FROM payment WHERE order_id = ${orderId}::uuid`
      return step(tx, row)
    })
  }
}

async function timed<T>(operation: 'charge' | 'refund', call: () => Promise<T>): Promise<T> {
  const started = performance.now()
  try {
    const result = await call()
    const declined = (result as { status?: string } | undefined)?.status === 'declined'
    metrics.providerDuration.observe({ operation, outcome: declined ? 'declined' : 'ok' }, secondsSince(started))
    return result
  } catch (error) {
    metrics.providerDuration.observe({ operation, outcome: 'error' }, secondsSince(started))
    throw error
  }
}
