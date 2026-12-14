// Places orders through the gateway while a command runs (an upgrade, killed pods), then checks
// that nothing was lost or doubled: every request answered 201, every order reached a final state,
// every confirmed order has one succeeded payment, every cancelled one a refunded or skipped
// payment, and the stock went down by exactly the number of confirmed orders.
// Usage: node scripts/under-load.ts [--allow-timeouts] <command> [args...]
// --allow-timeouts accepts orders cancelled by the saga timeout (a crashed consumer holds its
// partitions until the session times out); without it every order must be CONFIRMED.
import { spawn } from 'node:child_process'
import { randomUUID } from 'node:crypto'

const GATEWAY = process.env.GATEWAY_URL ?? 'http://localhost:8088'
const SKU = 'mugs'
const SETTLE_MS = 90_000
const FINAL = ['CONFIRMED', 'REJECTED', 'CANCELLED']

const argv = process.argv.slice(2)
const allowTimeouts = argv[0] === '--allow-timeouts'
const [command, ...args] = allowTimeouts ? argv.slice(1) : argv
if (!command) {
  console.error('usage: node scripts/under-load.ts [--allow-timeouts] <command> [args...]')
  process.exit(2)
}

const sleep = (ms: number) => new Promise((resolve) => setTimeout(resolve, ms))
const getJson = async <T>(path: string): Promise<T | null> => {
  const response = await fetch(`${GATEWAY}${path}`)
  if (response.status === 404) return null
  if (!response.ok) throw new Error(`GET ${path}: ${response.status}`)
  return (await response.json()) as T
}
const stock = async () => (await getJson<{ available: number }>(`/stock/${SKU}`))!.available

await fetch(`${GATEWAY}/stock/${SKU}`, {
  method: 'PUT',
  headers: { 'content-type': 'application/json' },
  body: JSON.stringify({ available: 1_000_000 }),
})
const before = await stock()

let running = true
const answers = new Map<string, number>()
const ids: string[] = []
const count = (map: Map<string, number>, key: string) => map.set(key, (map.get(key) ?? 0) + 1)

const load = (async () => {
  while (running) {
    try {
      const response = await fetch(`${GATEWAY}/orders`, {
        method: 'POST',
        headers: { 'content-type': 'application/json', 'idempotency-key': randomUUID() },
        body: JSON.stringify({ customerId: `load-${randomUUID().slice(0, 8)}`, items: [{ sku: SKU, quantity: 1 }] }),
      })
      count(answers, String(response.status))
      if (response.status === 201) ids.push(((await response.json()) as { id: string }).id)
      else await response.text()
    } catch (error) {
      count(answers, (error as { cause?: { code?: string } }).cause?.code ?? 'network error')
    }
    await sleep(20)
  }
})()

const started = Date.now()
const exitCode = await new Promise<number>((resolve) => {
  spawn(command, args, { stdio: 'inherit' }).on('exit', (code) => resolve(code ?? 1))
})
running = false
await load

const deadline = Date.now() + SETTLE_MS
const states = new Map<string, number>()
const mismatches = new Map<string, number>()
for (const id of ids) {
  let order: { status: string; reason: string | null } | null = null
  for (;;) {
    order = await getJson<{ status: string; reason: string | null }>(`/orders/${id}`)
    if ((order && FINAL.includes(order.status)) || Date.now() > deadline) break
    await sleep(200)
  }
  const state = order ? (order.reason ? `${order.status} (${order.reason})` : order.status) : 'missing'
  count(states, state)
  const expected =
    order?.status === 'CONFIRMED' ? ['SUCCEEDED'] : order?.status === 'CANCELLED' ? ['REFUNDED', 'SKIPPED'] : null
  if (!expected) continue
  let payment: { status: string } | null = null
  for (;;) {
    payment = await getJson<{ status: string }>(`/payments/${id}`)
    if ((payment && expected.includes(payment.status)) || Date.now() > deadline) break
    await sleep(200)
  }
  if (!payment || !expected.includes(payment.status))
    count(mismatches, `${state} with payment ${payment?.status ?? 'missing'}`)
}

const confirmed = states.get('CONFIRMED') ?? 0
let taken = before - (await stock())
while (taken !== confirmed && Date.now() < deadline) {
  await sleep(500)
  taken = before - (await stock())
}

const accepted = allowTimeouts ? ['CONFIRMED', 'CANCELLED (payment_timeout)'] : ['CONFIRMED']
const ok =
  exitCode === 0 &&
  ids.length > 0 &&
  answers.size === 1 &&
  answers.has('201') &&
  [...states.keys()].every((state) => accepted.includes(state)) &&
  mismatches.size === 0 &&
  taken === confirmed
console.log(
  JSON.stringify(
    {
      command: [command, ...args].join(' '),
      commandExit: exitCode,
      seconds: Math.round((Date.now() - started) / 1000),
      responses: Object.fromEntries(answers),
      orders: ids.length,
      states: Object.fromEntries(states),
      paymentMismatches: Object.fromEntries(mismatches),
      stockTaken: taken,
      ok,
    },
    null,
    2,
  ),
)
process.exit(ok ? 0 : 1)
