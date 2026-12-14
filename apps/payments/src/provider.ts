import { randomUUID } from 'node:crypto'

export interface ChargeResult {
  status: 'succeeded' | 'declined'
  paymentId: string
}

export interface PaymentProvider {
  charge(idempotencyKey: string, customerId: string, amountCents: number): Promise<ChargeResult>
  refund(paymentId: string): Promise<void>
}

export const PAYMENT_PROVIDER = Symbol('PAYMENT_PROVIDER')

// Stands in for a card processor. Like a real one it is idempotent: a retried charge with the same
// key returns the first result instead of charging twice, which is what makes redelivery safe.
// Customers whose id starts with "declined" are declined and those starting with "slow" wait
// `slowMs`, so tests and the demo can choose an outcome.
export class FakePaymentProvider implements PaymentProvider {
  private readonly charges = new Map<string, ChargeResult & { amountCents: number }>()
  readonly refunds = new Set<string>()
  chargeCalls = 0

  constructor(
    private readonly latencyMs = 0,
    private readonly slowMs = 0,
  ) {}

  async charge(idempotencyKey: string, customerId: string, amountCents: number): Promise<ChargeResult> {
    this.chargeCalls++
    await new Promise((resolve) => setTimeout(resolve, customerId.startsWith('slow') ? this.slowMs : this.latencyMs))
    const previous = this.charges.get(idempotencyKey)
    if (previous) {
      if (previous.amountCents !== amountCents) throw new Error('idempotency key reused with another amount')
      return { status: previous.status, paymentId: previous.paymentId }
    }
    const result: ChargeResult = {
      status: customerId.startsWith('declined') ? 'declined' : 'succeeded',
      paymentId: randomUUID(),
    }
    this.charges.set(idempotencyKey, { ...result, amountCents })
    return result
  }

  async refund(paymentId: string): Promise<void> {
    await new Promise((resolve) => setTimeout(resolve, this.latencyMs))
    this.refunds.add(paymentId)
  }
}
