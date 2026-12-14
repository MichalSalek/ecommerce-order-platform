import { describe, expect, it } from 'vitest'
import { FakePaymentProvider } from './provider.js'

describe('fake payment provider', () => {
  it('returns the first result for a repeated idempotency key', async () => {
    const provider = new FakePaymentProvider()
    const first = await provider.charge('order-1', 'cust-1', 1000)
    const second = await provider.charge('order-1', 'cust-1', 1000)
    expect(second).toEqual(first)
    expect(first.status).toBe('succeeded')
  })

  it('declines customers marked as declined', async () => {
    const provider = new FakePaymentProvider()
    expect((await provider.charge('order-2', 'declined-card', 1000)).status).toBe('declined')
  })
})
