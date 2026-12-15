// Reads the three databases and checks the invariants of scripts/consistency.ts once every order
// has settled. Exits with 1 on a violation.
// Usage: node scripts/check-consistency.ts [--kind] [--since <ISO time>] [--settle <seconds>]
//   Compose: connects to the stack's PostgreSQL on 127.0.0.1:5433 (POSTGRES_URL overrides).
//   --kind: runs psql inside each CloudNativePG pod with kubectl, so no password leaves the cluster.
//   --since: only orders created from then on are checked (every order still counts for orphans).
//   --settle: how long to wait for open orders and unpublished events to finish (default 120).
import { execFileSync } from 'node:child_process'
import pg from 'pg'
import { checkConsistency, type Snapshot } from './consistency.ts'

const args = process.argv.slice(2)
const option = (name: string) => {
  const i = args.indexOf(name)
  return i >= 0 ? args[i + 1] : undefined
}
const kind = args.includes('--kind')
const since = new Date(option('--since') ?? 0)
if (Number.isNaN(since.getTime())) throw new Error('--since must be an ISO time')
const settleMs = Number(option('--settle') ?? 120) * 1000
const BASE = process.env.POSTGRES_URL ?? 'postgresql://platform:platform@127.0.0.1:5433'

type Service = 'orders' | 'inventory' | 'payments'

// Every query returns one JSON value, so both drivers hand back the same text.
async function query<T>(service: Service, sql: string): Promise<T> {
  const wrapped = `SELECT coalesce(json_agg(t), '[]')::text FROM (${sql}) t`
  if (kind) {
    const out = execFileSync(
      'kubectl',
      [
        '-n',
        'shop',
        'exec',
        `${service}-db-1`,
        '-c',
        'postgres',
        '--',
        'psql',
        '-U',
        'postgres',
        '-d',
        service,
        '-Atq',
        '-c',
        wrapped,
      ],
      { encoding: 'utf8', maxBuffer: 256 * 1024 * 1024 },
    )
    return JSON.parse(out) as T
  }
  const client = new pg.Client({ connectionString: `${BASE}/${service}` })
  await client.connect()
  try {
    const { rows } = await client.query<{ json: string }>(`${wrapped.replace('::text', '::text AS json')}`)
    return JSON.parse(rows[0]!.json) as T
  } finally {
    await client.end()
  }
}

async function snapshot(): Promise<Snapshot> {
  const unpublished = async (service: Service) =>
    (
      await query<{ n: number }[]>(service, 'SELECT count(*)::int AS n FROM outbox_event WHERE published_at IS NULL')
    )[0]!.n
  const [orders, claims, reservations, payments, charges, o, i, p] = await Promise.all([
    query<Snapshot['orders']>(
      'orders',
      `SELECT id::text, status::text, created_at >= '${since.toISOString()}' AS "inScope" FROM orders`,
    ),
    query<Snapshot['claims']>(
      'orders',
      'SELECT order_id::text AS "orderId", returned_at IS NOT NULL AS returned FROM sale_claim',
    ),
    query<Snapshot['reservations']>('inventory', 'SELECT order_id::text AS "orderId", status::text FROM reservation'),
    query<Snapshot['payments']>(
      'payments',
      'SELECT order_id::text AS "orderId", status::text, payment_id::text AS "paymentId", amount_cents AS "amountCents" FROM payment',
    ),
    query<Snapshot['charges']>(
      'payments',
      'SELECT payment_id::text AS "paymentId", status, amount_cents AS "amountCents", refunded_at IS NOT NULL AS refunded FROM fake_provider_charge',
    ),
    unpublished('orders'),
    unpublished('inventory'),
    unpublished('payments'),
  ])
  return { orders, claims, reservations, payments, charges, unpublished: { orders: o, inventory: i, payments: p } }
}

// Orders still in flight, payments still being charged or refunded and events not yet published
// are not violations while the system is working on them.
function busy(s: Snapshot): boolean {
  const status = new Map(s.orders.map((o) => [o.id, o.status]))
  return (
    s.orders.some((o) => o.inScope && (o.status === 'PENDING' || o.status === 'RESERVED')) ||
    s.payments.some((p) => p.status === 'CHARGING' || p.status === 'REFUNDING') ||
    // A reservation still held for an order that has already ended: inventory has not caught up.
    s.reservations.some((r) => r.status === 'RESERVED' && status.get(r.orderId) !== 'RESERVED') ||
    Object.values(s.unpublished).some((n) => n > 0)
  )
}

const deadline = Date.now() + settleMs
let current = await snapshot()
while (busy(current) && Date.now() < deadline) {
  await new Promise((resolve) => setTimeout(resolve, 2000))
  current = await snapshot()
}
const verdict = checkConsistency(current)
console.log(JSON.stringify(verdict, null, 2))
if (!verdict.ok) process.exit(1)
