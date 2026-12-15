// k6 load test: an open model (new buyers arrive at a set rate whether or not the system keeps
// up, as on a sale day), so a slow system shows up as latency and errors, not as fewer requests.
//
//   k6 run -e BASE_URL=http://localhost:8088 -e RATE=200 -e DURATION=60s load/orders.js
//
// SKUS      comma-separated SKUs; each buyer takes one unit of one of them (default brass-lamp)
// STOCK     units put in stock for each SKU before the run (default 1000000)
// SALE      units of a flash-sale limit opened on each SKU; 0 closes any open sale (default 0)
// RATE      buyers per second after a 10 s ramp (default 100)
// DURATION  how long the rate holds (default 60s)
// SUMMARY   file for the JSON summary (default: none)
// INVENTORY_URL  where PUT /stock goes, for Compose (default BASE_URL)
import http from 'k6/http'
import { check } from 'k6'
import { Counter } from 'k6/metrics'

const BASE = __ENV.BASE_URL || 'http://localhost:8088'
// Compose publishes each service on its own port; on Kubernetes the gateway routes by path.
const INVENTORY = __ENV.INVENTORY_URL || BASE
const SKUS = (__ENV.SKUS || 'brass-lamp').split(',')
const STOCK = Number(__ENV.STOCK || 1000000)
const SALE = Number(__ENV.SALE || 0)
const RATE = Number(__ENV.RATE || 100)
const DURATION = __ENV.DURATION || '60s'

const accepted = new Counter('orders_accepted')
const soldOut = new Counter('orders_sold_out')

// 409 sold_out is a correct answer to a buyer, not a failed request.
http.setResponseCallback(http.expectedStatuses(200, 201, 409))

export const options = {
  discardResponseBodies: false,
  scenarios: {
    buyers: {
      executor: 'ramping-arrival-rate',
      startRate: 0,
      timeUnit: '1s',
      preAllocatedVUs: Math.max(50, RATE),
      maxVUs: Math.max(200, RATE * 5),
      stages: [
        { target: RATE, duration: '10s' },
        { target: RATE, duration: DURATION },
      ],
    },
  },
  thresholds: {
    http_req_failed: ['rate<0.001'],
    checks: ['rate>0.999'],
  },
  summaryTrendStats: ['avg', 'med', 'p(90)', 'p(95)', 'p(99)', 'max'],
}

const json = { headers: { 'content-type': 'application/json' } }

export function setup() {
  for (const sku of SKUS) {
    const stock = http.put(`${INVENTORY}/stock/${sku}`, JSON.stringify({ available: STOCK }), json)
    if (stock.status !== 200) throw new Error(`PUT /stock/${sku}: ${stock.status}`)
    const sale =
      SALE > 0
        ? http.put(`${BASE}/flash-sales/${sku}`, JSON.stringify({ units: SALE }), json)
        : http.del(`${BASE}/flash-sales/${sku}`, null, { responseCallback: http.expectedStatuses(200, 404) })
    if (sale.status !== 200 && sale.status !== 404) throw new Error(`flash sale of ${sku}: ${sale.status}`)
  }
  return { startedAt: new Date().toISOString() }
}

export default function () {
  const sku = SKUS[Math.floor(Math.random() * SKUS.length)]
  const response = http.post(
    `${BASE}/orders`,
    JSON.stringify({ customerId: `k6-${__VU}-${__ITER}`, items: [{ sku, quantity: 1 }] }),
    {
      headers: { 'content-type': 'application/json', 'idempotency-key': `k6-${__VU}-${__ITER}-${Date.now()}` },
      tags: { name: 'POST /orders' },
    },
  )
  const ok = check(response, {
    'order placed or sold out': (r) => r.status === 201 || (r.status === 409 && r.json('code') === 'sold_out'),
  })
  if (ok && response.status === 201) accepted.add(1)
  if (ok && response.status === 409) soldOut.add(1)
}

export function handleSummary(data) {
  const out = { stdout: textLine(data) }
  if (__ENV.SUMMARY) out[__ENV.SUMMARY] = JSON.stringify(data, null, 2)
  return out
}

function textLine(data) {
  const m = data.metrics
  const d = m.http_req_duration.values
  const count = (name) => (m[name] ? m[name].values.count : 0)
  return [
    `requests ${m.http_reqs.values.count} (${m.http_reqs.values.rate.toFixed(1)}/s), failed ${(m.http_req_failed.values.rate * 100).toFixed(2)}%`,
    `accepted ${count('orders_accepted')}, sold out ${count('orders_sold_out')}`,
    `latency ms: median ${d.med.toFixed(1)}, p95 ${d['p(95)'].toFixed(1)}, p99 ${d['p(99)'].toFixed(1)}, max ${d.max.toFixed(1)}`,
    `dropped arrivals ${count('dropped_iterations')}`,
    '',
  ].join('\n')
}
