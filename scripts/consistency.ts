// The invariants that must hold across the three databases once every order has settled. A pure
// function over rows, so its rules are unit-tested; scripts/check-consistency.ts reads the rows.

export interface Snapshot {
  // Every order, with whether it belongs to the run being checked.
  orders: { id: string; status: string; inScope: boolean }[]
  reservations: { orderId: string; status: string }[]
  payments: { orderId: string; status: string; paymentId: string | null; amountCents: number }[]
  // The fake provider's own records: what was actually charged and refunded.
  charges: { paymentId: string; status: string; amountCents: number; refunded: boolean }[]
  claims: { orderId: string; returned: boolean }[]
  unpublished: Record<string, number>
}

export interface Verdict {
  ok: boolean
  counts: Record<string, number>
  violations: string[]
}

const FINAL = new Set(['CONFIRMED', 'REJECTED', 'CANCELLED'])
const NOT_CHARGED = new Set(['REFUNDED', 'SKIPPED', 'FAILED'])
const MAX_LISTED = 20

export function checkConsistency(snapshot: Snapshot): Verdict {
  const violations: string[] = []
  const fail = (message: string) => violations.push(message)
  const known = new Set(snapshot.orders.map((o) => o.id))
  const reservation = new Map(snapshot.reservations.map((r) => [r.orderId, r.status]))
  const payment = new Map(snapshot.payments.map((p) => [p.orderId, p]))
  const claims = new Map<string, boolean[]>()
  for (const c of snapshot.claims) claims.set(c.orderId, [...(claims.get(c.orderId) ?? []), c.returned])

  const counts: Record<string, number> = {}
  for (const order of snapshot.orders) {
    if (!order.inScope) continue
    counts[order.status] = (counts[order.status] ?? 0) + 1
    const r = reservation.get(order.id)
    const p = payment.get(order.id)
    const returned = claims.get(order.id) ?? []
    const where = `order ${order.id} ${order.status}`
    if (!FINAL.has(order.status)) {
      fail(`${where}: not settled`)
      continue
    }
    if (order.status === 'CONFIRMED') {
      if (r !== 'COMMITTED') fail(`${where}: reservation ${r ?? 'missing'}, expected COMMITTED`)
      if (p?.status !== 'SUCCEEDED') fail(`${where}: payment ${p?.status ?? 'missing'}, expected SUCCEEDED`)
      if (returned.some(Boolean)) fail(`${where}: flash-sale units given back`)
    } else {
      if (r !== undefined && r !== 'RELEASED' && r !== 'REJECTED') fail(`${where}: reservation ${r} still holds stock`)
      if (p && !NOT_CHARGED.has(p.status)) fail(`${where}: payment ${p.status}, expected no charge`)
      if (returned.some((x) => !x)) fail(`${where}: flash-sale units not given back`)
    }
  }

  for (const r of snapshot.reservations) if (!known.has(r.orderId)) fail(`reservation for unknown order ${r.orderId}`)
  for (const p of snapshot.payments) if (!known.has(p.orderId)) fail(`payment for unknown order ${p.orderId}`)

  // Money: what the provider kept is exactly what the succeeded payments say, charge by charge.
  const kept = new Map(
    snapshot.charges.filter((c) => c.status === 'succeeded' && !c.refunded).map((c) => [c.paymentId, c]),
  )
  const succeeded = snapshot.payments.filter((p) => p.status === 'SUCCEEDED')
  for (const p of succeeded) {
    const charge = p.paymentId ? kept.get(p.paymentId) : undefined
    if (!charge) fail(`payment of order ${p.orderId} SUCCEEDED without a kept charge`)
    else if (charge.amountCents !== p.amountCents)
      fail(`payment of order ${p.orderId}: charged ${charge.amountCents}, recorded ${p.amountCents}`)
  }
  const paid = new Set(succeeded.map((p) => p.paymentId))
  for (const c of kept.values())
    if (!paid.has(c.paymentId)) fail(`charge ${c.paymentId} kept without a succeeded payment`)

  for (const [service, n] of Object.entries(snapshot.unpublished))
    if (n > 0) fail(`${service}: ${n} events not published`)

  const listed = violations.slice(0, MAX_LISTED)
  if (violations.length > MAX_LISTED) listed.push(`... and ${violations.length - MAX_LISTED} more`)
  return { ok: violations.length === 0, counts, violations: listed }
}
