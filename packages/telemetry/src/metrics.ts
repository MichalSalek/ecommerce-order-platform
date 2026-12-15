import { collectDefaultMetrics, Counter, Gauge, Histogram, Registry } from '@prometheus-io/client'

// One registry per process, served on GET /metrics. Gauges that come from a query (outbox and
// payments backlog) describe the whole database of a service, so every pod of that service reports
// the same value; alerts take the max over the pods.
export const registry = new Registry()
const registers = [registry]
const seconds = [0.005, 0.01, 0.025, 0.05, 0.1, 0.25, 0.5, 1, 2.5, 5, 10]

export const metrics = {
  httpDuration: new Histogram({
    name: 'http_server_request_duration_seconds',
    help: 'HTTP requests by method, route template and status code',
    labelNames: ['method', 'route', 'status_code'] as const,
    buckets: seconds,
    registers,
  }),
  messages: new Counter({
    name: 'eop_messages_total',
    help: 'Kafka message attempts by outcome: ok, retry (the attempt failed) or dead_letter',
    labelNames: ['topic', 'event', 'outcome'] as const,
    registers,
  }),
  messageDuration: new Histogram({
    name: 'eop_message_duration_seconds',
    help: 'Time a handler took for one attempt',
    labelNames: ['topic', 'event'] as const,
    buckets: seconds,
    registers,
  }),
  inboxDuplicates: new Counter({
    name: 'eop_inbox_duplicates_total',
    help: 'Messages delivered again and skipped by the inbox',
    labelNames: ['consumer'] as const,
    registers,
  }),
  outboxPublished: new Counter({
    name: 'eop_outbox_published_total',
    help: 'Outbox events published to Kafka',
    labelNames: ['topic'] as const,
    registers,
  }),
  outboxPending: new Gauge({
    name: 'eop_outbox_pending_events',
    help: 'Outbox events not yet published',
    registers,
  }),
  outboxOldest: new Gauge({
    name: 'eop_outbox_oldest_pending_seconds',
    help: 'Age of the oldest outbox event not yet published, 0 when there is none',
    registers,
  }),
  ordersFinished: new Counter({
    name: 'eop_orders_finished_total',
    help: 'Orders that reached a final state, by state and reason',
    labelNames: ['status', 'reason'] as const,
    registers,
  }),
  sagaDuration: new Histogram({
    name: 'eop_saga_duration_seconds',
    help: 'Time from placing an order to its final state',
    labelNames: ['status'] as const,
    buckets: [0.05, 0.1, 0.25, 0.5, 1, 2, 5, 10, 30],
    registers,
  }),
  providerDuration: new Histogram({
    name: 'eop_payment_provider_duration_seconds',
    help: 'Payment provider calls by operation and outcome: ok, declined or error',
    labelNames: ['operation', 'outcome'] as const,
    buckets: seconds,
    registers,
  }),
  paymentsPending: new Gauge({
    name: 'eop_payments_pending',
    help: 'Payments waiting for a provider call, by status',
    labelNames: ['status'] as const,
    registers,
  }),
  saleSoldOut: new Counter({
    name: 'eop_flash_sale_sold_out_total',
    help: 'Orders refused because a flash sale had no units left, by where it was seen: hint or database',
    labelNames: ['source'] as const,
    registers,
  }),
  soldOutHintErrors: new Counter({
    name: 'eop_sold_out_hint_errors_total',
    help: 'Calls to the Redis sold-out hint that failed; the order then goes to the database',
    registers,
  }),
  paymentsOldest: new Gauge({
    name: 'eop_payments_oldest_pending_seconds',
    help: 'Age of the oldest payment waiting for a provider call, 0 when there is none',
    registers,
  }),
}

let collectingProcess = false

// CPU, memory, event loop lag and garbage collection of this process.
export function collectProcessMetrics(): void {
  if (collectingProcess) return
  collectingProcess = true
  collectDefaultMetrics({ register: registry })
}

export function secondsSince(startedMs: number): number {
  return (performance.now() - startedMs) / 1000
}
