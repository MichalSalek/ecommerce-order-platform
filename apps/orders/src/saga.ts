export type OrderStatus = 'PENDING' | 'RESERVED' | 'CONFIRMED' | 'REJECTED' | 'CANCELLED'

export type SagaInput =
  | { kind: 'InventoryReserved' }
  | { kind: 'InventoryRejected'; reason: string }
  | { kind: 'PaymentSucceeded' }
  | { kind: 'PaymentFailed' }
  | { kind: 'Timeout' }

export type Transition =
  | { to: 'RESERVED' }
  | { to: 'REJECTED'; reason: string }
  | { to: 'CONFIRMED'; emit: 'OrderConfirmed@1' }
  | { to: 'CANCELLED'; reason: 'payment_failed' | 'payment_timeout'; emit: 'OrderCancelled@1' }

const OPEN: readonly OrderStatus[] = ['PENDING', 'RESERVED']

// The whole saga in one pure function. Stock and payment events come from two topics, so they can
// arrive in either order: a payment can be processed before the reservation that caused it. Every
// input is therefore judged against the current state, and an input that no longer matters
// (a payment after a timeout, a reservation after a confirmation) returns null and changes nothing.
export function decide(from: OrderStatus, input: SagaInput): Transition | null {
  switch (input.kind) {
    case 'InventoryReserved':
      return from === 'PENDING' ? { to: 'RESERVED' } : null
    case 'InventoryRejected':
      return from === 'PENDING' ? { to: 'REJECTED', reason: input.reason } : null
    case 'PaymentSucceeded':
      return OPEN.includes(from) ? { to: 'CONFIRMED', emit: 'OrderConfirmed@1' } : null
    case 'PaymentFailed':
      return OPEN.includes(from) ? { to: 'CANCELLED', reason: 'payment_failed', emit: 'OrderCancelled@1' } : null
    case 'Timeout':
      return OPEN.includes(from) ? { to: 'CANCELLED', reason: 'payment_timeout', emit: 'OrderCancelled@1' } : null
  }
}
