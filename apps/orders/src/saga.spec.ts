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

  it('answers every state and input as listed', () => {
    const inputs = {
      InventoryReserved: { kind: 'InventoryReserved' },
      InventoryRejected: { kind: 'InventoryRejected', reason: 'out_of_stock' },
      PaymentSucceeded: { kind: 'PaymentSucceeded' },
      PaymentFailed: { kind: 'PaymentFailed' },
      Timeout: { kind: 'Timeout' },
    } as const
    const confirm = { to: 'CONFIRMED', emit: 'OrderConfirmed@1' }
    const failed = { to: 'CANCELLED', reason: 'payment_failed', emit: 'OrderCancelled@1' }
    const timedOut = { to: 'CANCELLED', reason: 'payment_timeout', emit: 'OrderCancelled@1' }
    const table: Record<OrderStatus, Record<keyof typeof inputs, object | null>> = {
      PENDING: {
        InventoryReserved: { to: 'RESERVED' },
        InventoryRejected: { to: 'REJECTED', reason: 'out_of_stock' },
        PaymentSucceeded: confirm,
        PaymentFailed: failed,
        Timeout: timedOut,
      },
      RESERVED: {
        InventoryReserved: null,
        InventoryRejected: null,
        PaymentSucceeded: confirm,
        PaymentFailed: failed,
        Timeout: timedOut,
      },
      CONFIRMED: {
        InventoryReserved: null,
        InventoryRejected: null,
        PaymentSucceeded: null,
        PaymentFailed: null,
        Timeout: null,
      },
      REJECTED: {
        InventoryReserved: null,
        InventoryRejected: null,
        PaymentSucceeded: null,
        PaymentFailed: null,
        Timeout: null,
      },
      CANCELLED: {
        InventoryReserved: null,
        InventoryRejected: null,
        PaymentSucceeded: null,
        PaymentFailed: null,
        Timeout: null,
      },
    }
    for (const [status, row] of Object.entries(table) as [OrderStatus, Record<keyof typeof inputs, object | null>][])
      for (const [name, expected] of Object.entries(row) as [keyof typeof inputs, object | null][])
        expect(decide(status, inputs[name]), `${status} + ${name}`).toEqual(expected)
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
