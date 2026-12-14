import { z } from 'zod'

const orderId = z.uuid()
const sku = z.string().min(1).max(64)
const cents = z.number().int().nonnegative()

export const orderItem = z.object({
  sku,
  quantity: z.number().int().min(1).max(10),
  unitPriceCents: cents,
})
export type OrderItem = z.infer<typeof orderItem>

// One schema per event type and version. A new version is added next to the old one; the old one
// stays as long as messages of that version can still be read from a topic.
export const eventSchemas = {
  'OrderPlaced@1': z.object({
    orderId,
    customerId: z.string().min(1).max(64),
    items: z.array(orderItem).min(1).max(20),
    totalCents: cents,
  }),
  'OrderConfirmed@1': z.object({ orderId }),
  'OrderCancelled@1': z.object({
    orderId,
    reason: z.enum(['payment_failed', 'payment_timeout']),
  }),
  'InventoryReserved@1': z.object({
    orderId,
    customerId: z.string().min(1).max(64),
    totalCents: cents,
  }),
  'InventoryRejected@1': z.object({ orderId, sku, reason: z.enum(['out_of_stock', 'unknown_sku']) }),
  'InventoryReleased@1': z.object({ orderId }),
  'PaymentSucceeded@1': z.object({ orderId, paymentId: z.uuid(), amountCents: cents }),
  'PaymentFailed@1': z.object({ orderId, reason: z.enum(['declined']) }),
  'PaymentRefunded@1': z.object({ orderId, paymentId: z.uuid(), amountCents: cents }),
} as const

export type EventName = keyof typeof eventSchemas
export type EventType = EventName extends `${infer T}@${number}` ? T : never
export type PayloadOf<N extends EventName> = z.infer<(typeof eventSchemas)[N]>
