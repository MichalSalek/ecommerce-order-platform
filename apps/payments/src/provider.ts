import { randomUUID } from 'node:crypto'
import type { SqlClient } from '@eop/messaging'

export interface ChargeResult {
  status: 'succeeded' | 'declined'
  paymentId: string
}

export interface PaymentProvider {
  charge(idempotencyKey: string, customerId: string, amountCents: number): Promise<ChargeResult>
  refund(paymentId: string): Promise<void>
}

export const PAYMENT_PROVIDER = Symbol('PAYMENT_PROVIDER')

const sleep = (ms: number) => new Promise((resolve) => setTimeout(resolve, ms))

// Stands in for a card processor. Like a real one it is idempotent: a repeated charge with the same
// key returns the first result instead of charging twice, which is what makes a repeated call safe.
// Its records sit in a table of the payments database, so every pod gets the same answer, also
// after a restart, as it would from a real processor. Customers whose id starts with "declined" are
// declined and those starting with "slow" wait `slowMs`, so tests and the demo can choose an outcome.
export class FakePaymentProvider implements PaymentProvider {
  constructor(
    private readonly db: SqlClient,
    private readonly latencyMs = 0,
    private readonly slowMs = 0,
  ) {}

  async charge(idempotencyKey: string, customerId: string, amountCents: number): Promise<ChargeResult> {
    await sleep(customerId.startsWith('slow') ? this.slowMs : this.latencyMs)
    const status: ChargeResult['status'] = customerId.startsWith('declined') ? 'declined' : 'succeeded'
    await this.db.$executeRaw`
      INSERT INTO fake_provider_charge (idempotency_key, payment_id, status, amount_cents)
      VALUES (${idempotencyKey}, ${randomUUID()}::uuid, ${status}, ${amountCents})
      ON CONFLICT (idempotency_key) DO NOTHING`
    const [first] = await this.db.$queryRaw<
      { payment_id: string; status: ChargeResult['status']; amount_cents: number }[]
    >`SELECT payment_id, status, amount_cents FROM fake_provider_charge WHERE idempotency_key = ${idempotencyKey}`
    if (!first) throw new Error(`charge ${idempotencyKey} was not recorded`)
    if (first.amount_cents !== amountCents) throw new Error('idempotency key reused with another amount')
    return { status: first.status, paymentId: first.payment_id }
  }

  async refund(paymentId: string): Promise<void> {
    await sleep(this.latencyMs)
    const refunded = await this.db.$executeRaw`
      UPDATE fake_provider_charge SET refunded_at = coalesce(refunded_at, now())
      WHERE payment_id = ${paymentId}::uuid AND status = 'succeeded'`
    if (refunded === 0) throw new Error(`no successful charge ${paymentId} to refund`)
  }
}
