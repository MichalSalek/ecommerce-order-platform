import { Inject, Injectable } from '@nestjs/common'
import { type AnyEnvelope, createEvent, type Envelope, type OrderItem, TOPICS } from '@eop/contracts'
import { claimInbox, type SqlClient } from '@eop/messaging'
import { appendToOutbox } from '@eop/outbox'
import { DB, type Db, inTransaction } from './db.js'

export const RESERVATIONS_CONSUMER = 'inventory-reservations'

class Rejected extends Error {
  constructor(
    readonly sku: string,
    readonly reason: 'out_of_stock' | 'unknown_sku',
  ) {
    super(`${sku}: ${reason}`)
  }
}

@Injectable()
export class Reservations {
  constructor(@Inject(DB) private readonly db: Db) {}

  async handle(event: AnyEnvelope): Promise<void> {
    switch (event.name) {
      case 'OrderPlaced@1':
        await this.reserve(event)
        return
      case 'OrderCancelled@1':
        return this.release(event.id, event.payload.orderId)
      case 'OrderConfirmed@1':
        return this.commit(event.id, event.payload.orderId)
      default:
        return
    }
  }

  // All lines of an order are reserved in one transaction or none is. Each line is one conditional
  // UPDATE: PostgreSQL locks the stock row, re-checks `available >= quantity` against the committed
  // value and either decrements it or touches nothing. No read-then-write gap, so two buyers can
  // never both take the last unit. Lines are locked in SKU order, so two orders that share
  // products cannot deadlock each other. The order is by bytes, not localeCompare: it has to be the
  // same in every process that takes stock, whatever its locale and whatever language it is written in.
  async reserve(event: Envelope<'OrderPlaced@1'>): Promise<'reserved' | 'rejected' | 'duplicate'> {
    const { orderId, customerId, totalCents } = event.payload
    const items = [...event.payload.items].sort((a, b) => Buffer.compare(Buffer.from(a.sku), Buffer.from(b.sku)))
    const run = inTransaction(this.db)
    try {
      return await run(async (tx) => {
        if (!(await claimInbox(tx, RESERVATIONS_CONSUMER, event.id))) return 'duplicate'
        for (const item of items) {
          const updated = await tx.$executeRaw`
            UPDATE stock SET available = available - ${item.quantity}
            WHERE sku = ${item.sku} AND available >= ${item.quantity}`
          if (updated === 0) {
            const [row] = await tx.$queryRaw<unknown[]>`SELECT 1 FROM stock WHERE sku = ${item.sku}`
            throw new Rejected(item.sku, row ? 'out_of_stock' : 'unknown_sku')
          }
        }
        await this.saveReservation(tx, orderId, 'RESERVED', items)
        await appendToOutbox(tx, TOPICS.inventory, [
          createEvent('InventoryReserved@1', 'inventory', { orderId, customerId, totalCents }),
        ])
        return 'reserved'
      })
    } catch (error) {
      if (!(error instanceof Rejected)) throw error
      // The failed transaction rolled back every line it had already taken; record the rejection
      // in a fresh one.
      return run(async (tx) => {
        if (!(await claimInbox(tx, RESERVATIONS_CONSUMER, event.id))) return 'duplicate'
        await this.saveReservation(tx, orderId, 'REJECTED', items)
        await appendToOutbox(tx, TOPICS.inventory, [
          createEvent('InventoryRejected@1', 'inventory', { orderId, sku: error.sku, reason: error.reason }),
        ])
        return 'rejected'
      })
    }
  }

  // Compensation. Releasing only a RESERVED row makes it safe to run twice and harmless for an
  // order whose stock was never taken.
  async release(messageId: string, orderId: string): Promise<void> {
    await inTransaction(this.db)(async (tx) => {
      if (!(await claimInbox(tx, RESERVATIONS_CONSUMER, messageId))) return
      const [reservation] = await tx.$queryRaw<{ items: OrderItem[] }[]>`
        UPDATE reservation SET status = 'RELEASED', updated_at = now()
        WHERE order_id = ${orderId}::uuid AND status = 'RESERVED' RETURNING items`
      if (!reservation) return
      for (const item of reservation.items) {
        await tx.$executeRaw`UPDATE stock SET available = available + ${item.quantity} WHERE sku = ${item.sku}`
      }
      await appendToOutbox(tx, TOPICS.inventory, [createEvent('InventoryReleased@1', 'inventory', { orderId })])
    })
  }

  async commit(messageId: string, orderId: string): Promise<void> {
    await inTransaction(this.db)(async (tx) => {
      if (!(await claimInbox(tx, RESERVATIONS_CONSUMER, messageId))) return
      await tx.$executeRaw`
        UPDATE reservation SET status = 'COMMITTED', updated_at = now()
        WHERE order_id = ${orderId}::uuid AND status = 'RESERVED'`
    })
  }

  private async saveReservation(
    tx: SqlClient,
    orderId: string,
    status: 'RESERVED' | 'REJECTED',
    items: OrderItem[],
  ): Promise<void> {
    await tx.$executeRaw`
      INSERT INTO reservation (order_id, status, items)
      VALUES (${orderId}::uuid, ${status}::"ReservationStatus", ${JSON.stringify(items)}::jsonb)`
  }
}
