// Walks the running stack (Docker Compose or the kind cluster) through the saga's outcomes and two small flash sales.
// Exits with 1 when an outcome differs from the expected one, so CI can run it as an end-to-end check.
import { randomUUID } from 'node:crypto'

// GATEWAY_URL points all three at one entry point (the Kubernetes gateway routes by path).
const GATEWAY = process.env.GATEWAY_URL
const ORDERS = GATEWAY ?? process.env.ORDERS_URL ?? 'http://localhost:3001'
const INVENTORY = GATEWAY ?? process.env.INVENTORY_URL ?? 'http://localhost:3002'
const PAYMENTS = GATEWAY ?? process.env.PAYMENTS_URL ?? 'http://localhost:3003'
// Where the trace links point; the services answer with X-Trace-Id when they export traces.
const JAEGER = process.env.JAEGER_URL ?? 'http://localhost:16686'
const FINAL = ['CONFIRMED', 'REJECTED', 'CANCELLED']

interface Order {
  id: string
  status: string
  reason: string | null
}

async function place(customerId: string, sku: string, quantity: number, key: string = randomUUID()) {
  const response = await fetch(`${ORDERS}/orders`, {
    method: 'POST',
    headers: { 'content-type': 'application/json', 'idempotency-key': key },
    body: JSON.stringify({ customerId, items: [{ sku, quantity }] }),
  })
  if (response.status >= 400) throw new Error(`POST /orders: ${response.status} ${await response.text()}`)
  return {
    status: response.status,
    order: (await response.json()) as Order,
    traceId: response.headers.get('x-trace-id'),
  }
}

async function settled(id: string): Promise<Order> {
  const deadline = Date.now() + 60_000
  for (;;) {
    const order = (await (await fetch(`${ORDERS}/orders/${id}`)).json()) as Order
    if (FINAL.includes(order.status)) return order
    if (Date.now() > deadline) throw new Error(`order ${id} still ${order.status}`)
    await new Promise((resolve) => setTimeout(resolve, 200))
  }
}

async function setStock(sku: string, available: number): Promise<void> {
  const response = await fetch(`${INVENTORY}/stock/${sku}`, {
    method: 'PUT',
    headers: { 'content-type': 'application/json' },
    body: JSON.stringify({ available }),
  })
  if (!response.ok) throw new Error(`PUT /stock/${sku}: ${response.status}`)
}

async function stock(sku: string): Promise<number> {
  return ((await (await fetch(`${INVENTORY}/stock/${sku}`)).json()) as { available: number }).available
}

// Compensation is asynchronous: the order is cancelled first, the stock comes back a moment later.
async function stockSettlesAt(sku: string, expected: number): Promise<number> {
  const deadline = Date.now() + 10_000
  let available = await stock(sku)
  while (available !== expected && Date.now() < deadline) {
    await new Promise((resolve) => setTimeout(resolve, 200))
    available = await stock(sku)
  }
  return available
}

async function paymentSettles(orderId: string): Promise<string> {
  const deadline = Date.now() + 20_000
  for (;;) {
    const response = await fetch(`${PAYMENTS}/payments/${orderId}`)
    const status = response.ok ? ((await response.json()) as { status: string }).status : 'none yet'
    if (['REFUNDED', 'SKIPPED', 'FAILED'].includes(status) || Date.now() > deadline) return status
    await new Promise((resolve) => setTimeout(resolve, 250))
  }
}

let failures = 0
function report(label: string, actual: string, expected: string): void {
  const ok = actual === expected
  if (!ok) failures++
  console.log(`${ok ? 'ok  ' : 'FAIL'}  ${label.padEnd(34)} ${actual}${ok ? '' : `   (expected ${expected})`}`)
}
const outcome = (o: Order) => (o.reason ? `${o.status} (${o.reason})` : o.status)

await setStock('mugs', 20)
await setStock('carafe', 20)
await setStock('yoga-mat', 0)

const key = randomUUID()
const happy = await place('cust-anna', 'mugs', 1, key)
report('in stock, card works', outcome(await settled(happy.order.id)), 'CONFIRMED')

const retry = await place('cust-anna', 'mugs', 1, key)
report(
  'same request retried, same key',
  `${retry.status}, ${retry.order.id === happy.order.id ? 'same order' : 'new order'}`,
  '200, same order',
)

const declined = await place('declined-card', 'carafe', 1)
report('card declined', outcome(await settled(declined.order.id)), 'CANCELLED (payment_failed)')
report('stock after the declined card', String(await stockSettlesAt('carafe', 20)), '20')

const missing = await place('cust-ben', 'yoga-mat', 1)
report('product out of stock', outcome(await settled(missing.order.id)), 'REJECTED (out_of_stock)')

// Orders time out after 5 s in Compose and 10 s on Kubernetes; a "slow" customer's bank answers
// after 10 s and 13 s.
const slow = await place('slow-bank', 'carafe', 1)
report('payment slower than the timeout', outcome(await settled(slow.order.id)), 'CANCELLED (payment_timeout)')
report('stock after the timeout', String(await stockSettlesAt('carafe', 20)), '20')
report('late charge', await paymentSettles(slow.order.id), 'REFUNDED')
if (slow.traceId) console.log(`      the whole story of that order in one trace: ${JAEGER}/trace/${slow.traceId}`)

const BUYERS = 50
const UNITS = 10
await setStock('kitchen-timer', UNITS)
const started = Date.now()
const rush = await Promise.all(Array.from({ length: BUYERS }, (_, i) => place(`flash-buyer-${i}`, 'kitchen-timer', 1)))
const results = await Promise.all(rush.map((r) => settled(r.order.id)))
const count = (status: string) => results.filter((o) => o.status === status).length
report(
  `flash sale: ${BUYERS} buyers, ${UNITS} units`,
  `CONFIRMED ${count('CONFIRMED')}, REJECTED ${count('REJECTED')}, left ${await stock('kitchen-timer')}`,
  `CONFIRMED ${UNITS}, REJECTED ${BUYERS - UNITS}, left 0`,
)
console.log(`      all ${BUYERS} flash-sale orders settled in ${Date.now() - started} ms on this machine`)

// The same rush with a sales limit: the orders service refuses buyers past the limit itself, so
// they get 409 at once and no order, instead of an order that inventory rejects later.
const LIMITED = 30
const LIMIT = 5
await setStock('brass-lamp', LIMIT)
const opened = await fetch(`${ORDERS}/flash-sales/brass-lamp`, {
  method: 'PUT',
  headers: { 'content-type': 'application/json' },
  body: JSON.stringify({ units: LIMIT }),
})
if (!opened.ok) throw new Error(`PUT /flash-sales/brass-lamp: ${opened.status}`)
const limited = await Promise.all(
  Array.from({ length: LIMITED }, async (_, i) => {
    const response = await fetch(`${ORDERS}/orders`, {
      method: 'POST',
      headers: { 'content-type': 'application/json', 'idempotency-key': randomUUID() },
      body: JSON.stringify({ customerId: `limited-buyer-${i}`, items: [{ sku: 'brass-lamp', quantity: 1 }] }),
    })
    const body = (await response.json()) as Order & { code?: string }
    return response.status === 201 ? (await settled(body.id)).status : `${response.status} ${body.code}`
  }),
)
const tally = (value: string) => limited.filter((r) => r === value).length
report(
  `sales limit: ${LIMITED} buyers, ${LIMIT} units`,
  `CONFIRMED ${tally('CONFIRMED')}, refused ${tally('409 sold_out')}, left ${await stock('brass-lamp')}`,
  `CONFIRMED ${LIMIT}, refused ${LIMITED - LIMIT}, left 0`,
)

if (failures > 0) process.exit(1)
