import { describe, expect, it } from 'vitest'
import { decide, type OrderStatus } from './saga.js'

describe('order saga', () => {
  it('walks the happy path', () => {
    expect(decide('PENDING', { kind: 'InventoryReserved' })).toEqual({ to: 'RESERVED' })
    expect(decide('RESERVED', { kind: 'PaymentSucceeded' })).toEqual({ to: 'CONFIRMED', emit: 'OrderConfirmed@1' })
  })

  it('confirms when the payment is processed before the reservation event', () => {
    expect(decide('PENDING', { kind: 'PaymentSucceeded' })?.to).toBe('CONFIRMED')
    expect(decide('CONFIRMED', { kind: 'InventoryReserved' })).toBeNull()
  })

  it('rejects without compensation when stock is missing', () => {
    expect(decide('PENDING', { kind: 'InventoryRejected', reason: 'out_of_stock' })).toEqual({
      to: 'REJECTED',
      reason: 'out_of_stock',
    })
  })

  it('cancels and asks for compensation on a failed payment or a timeout', () => {
    expect(decide('RESERVED', { kind: 'PaymentFailed' })).toMatchObject({ to: 'CANCELLED', emit: 'OrderCancelled@1' })
    expect(decide('RESERVED', { kind: 'Timeout' })).toMatchObject({ to: 'CANCELLED', reason: 'payment_timeout' })
  })

  it('never leaves a final state', () => {
    const finals: OrderStatus[] = ['CONFIRMED', 'REJECTED', 'CANCELLED']
    const inputs = [
      { kind: 'InventoryReserved' },
      { kind: 'InventoryRejected', reason: 'out_of_stock' },
      { kind: 'PaymentSucceeded' },
      { kind: 'PaymentFailed' },
      { kind: 'Timeout' },
    ] as const
    for (const status of finals) for (const input of inputs) expect(decide(status, input)).toBeNull()
  })
})
