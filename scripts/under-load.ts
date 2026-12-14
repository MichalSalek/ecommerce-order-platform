// Places orders through the gateway while a command runs (an upgrade, killed pods), then checks
// that nothing was lost or doubled: every request answered 201, every order ended CONFIRMED and
// the stock went down by exactly the number of orders.
// Usage: node scripts/under-load.ts <command> [args...]
import { spawn } from 'node:child_process'
import { randomUUID } from 'node:crypto'

const GATEWAY = process.env.GATEWAY_URL ?? 'http://localhost:8088'
const SKU = 'mugs'
const SETTLE_MS = 30_000

const [command, ...args] = process.argv.slice(2)
if (!command) {
  console.error('usage: node scripts/under-load.ts <command> [args...]')
  process.exit(2)
}

async function stock(): Promise<number> {
  return ((await (await fetch(`${GATEWAY}/stock/${SKU}`)).json()) as { available: number }).available
}

await fetch(`${GATEWAY}/stock/${SKU}`, {
  method: 'PUT',
  headers: { 'content-type': 'application/json' },
  body: JSON.stringify({ available: 1_000_000 }),
})
const before = await stock()

let running = true
const answers = new Map<string, number>()
const ids: string[] = []
const count = (key: string) => answers.set(key, (answers.get(key) ?? 0) + 1)

const load = (async () => {
  while (running) {
    try {
      const response = await fetch(`${GATEWAY}/orders`, {
        method: 'POST',
        headers: { 'content-type': 'application/json', 'idempotency-key': randomUUID() },
        body: JSON.stringify({ customerId: `load-${randomUUID().slice(0, 8)}`, items: [{ sku: SKU, quantity: 1 }] }),
      })
      count(String(response.status))
      if (response.status === 201) ids.push(((await response.json()) as { id: string }).id)
      else await response.text()
    } catch (error) {
      count((error as { cause?: { code?: string } }).cause?.code ?? 'network error')
    }
    await new Promise((resolve) => setTimeout(resolve, 20))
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
for (const id of ids) {
  for (;;) {
    const order = (await (await fetch(`${GATEWAY}/orders/${id}`)).json()) as { status: string; reason: string | null }
    if (order.status !== 'PENDING' || Date.now() > deadline) {
      const key = order.reason ? `${order.status} (${order.reason})` : order.status
      states.set(key, (states.get(key) ?? 0) + 1)
      break
    }
    await new Promise((resolve) => setTimeout(resolve, 200))
  }
}
const taken = before - (await stock())

const confirmed = states.get('CONFIRMED') ?? 0
const ok =
  exitCode === 0 && answers.size === 1 && answers.has('201') && confirmed === ids.length && taken === ids.length
console.log(
  JSON.stringify(
    {
      command: [command, ...args].join(' '),
      commandExit: exitCode,
      seconds: Math.round((Date.now() - started) / 1000),
      responses: Object.fromEntries(answers),
      orders: ids.length,
      states: Object.fromEntries(states),
      stockTaken: taken,
      ok,
    },
    null,
    2,
  ),
)
process.exit(ok ? 0 : 1)
