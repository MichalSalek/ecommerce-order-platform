import { describe, expect, it } from 'vitest'
import { checkConsistency, type Snapshot } from './consistency.js'

const confirmed = (id: string): Snapshot => ({
  orders: [{ id, status: 'CONFIRMED', inScope: true }],
  reservations: [{ orderId: id, status: 'COMMITTED' }],
  payments: [{ orderId: id, status: 'SUCCEEDED', paymentId: `p-${id}`, amountCents: 100 }],
  charges: [{ paymentId: `p-${id}`, status: 'succeeded', amountCents: 100, refunded: false }],
  claims: [{ orderId: id, returned: false }],
  unpublished: { orders: 0, inventory: 0, payments: 0 },
})

describe('checkConsistency', () => {
  it('accepts a confirmed order with its stock, its charge and its flash-sale unit', () => {
    expect(checkConsistency(confirmed('a'))).toEqual({ ok: true, counts: { CONFIRMED: 1 }, violations: [] })
  })

  it('accepts a cancelled order whose stock, charge and unit all came back', () => {
    const verdict = checkConsistency({
      orders: [{ id: 'a', status: 'CANCELLED', inScope: true }],
      reservations: [{ orderId: 'a', status: 'RELEASED' }],
      payments: [{ orderId: 'a', status: 'REFUNDED', paymentId: 'p-a', amountCents: 100 }],
      charges: [{ paymentId: 'p-a', status: 'succeeded', amountCents: 100, refunded: true }],
      claims: [{ orderId: 'a', returned: true }],
      unpublished: {},
    })
    expect(verdict.ok).toBe(true)
  })

  it('finds an order left half way', () => {
    const snapshot = confirmed('a')
    snapshot.orders[0]!.status = 'RESERVED'
    expect(checkConsistency(snapshot).violations).toEqual(['order a RESERVED: not settled'])
  })

  it('finds a confirmed order whose stock was released', () => {
    const snapshot = confirmed('a')
    snapshot.reservations[0]!.status = 'RELEASED'
    expect(checkConsistency(snapshot).violations).toEqual([
      'order a CONFIRMED: reservation RELEASED, expected COMMITTED',
    ])
  })

  it('finds money kept for a cancelled order', () => {
    const snapshot = confirmed('a')
    snapshot.orders[0]!.status = 'CANCELLED'
    snapshot.reservations[0]!.status = 'RELEASED'
    snapshot.claims[0]!.returned = true
    expect(checkConsistency(snapshot).violations).toEqual(['order a CANCELLED: payment SUCCEEDED, expected no charge'])
  })

  it('finds a charge the provider kept that no payment knows about', () => {
    const snapshot = confirmed('a')
    snapshot.charges.push({ paymentId: 'stray', status: 'succeeded', amountCents: 50, refunded: false })
    expect(checkConsistency(snapshot).violations).toEqual(['charge stray kept without a succeeded payment'])
  })

  it('finds flash-sale units not given back, orphans and unpublished events', () => {
    const snapshot: Snapshot = {
      orders: [{ id: 'a', status: 'REJECTED', inScope: true }],
      reservations: [
        { orderId: 'a', status: 'REJECTED' },
        { orderId: 'ghost', status: 'RESERVED' },
      ],
      payments: [],
      charges: [],
      claims: [{ orderId: 'a', returned: false }],
      unpublished: { orders: 2 },
    }
    expect(checkConsistency(snapshot).violations).toEqual([
      'order a REJECTED: flash-sale units not given back',
      'reservation for unknown order ghost',
      'orders: 2 events not published',
    ])
  })

  it('checks only the orders of the run but knows every order for orphans', () => {
    const snapshot = confirmed('a')
    snapshot.orders.push({ id: 'old', status: 'PENDING', inScope: false })
    snapshot.reservations.push({ orderId: 'old', status: 'RESERVED' })
    expect(checkConsistency(snapshot).ok).toBe(true)
  })
})
