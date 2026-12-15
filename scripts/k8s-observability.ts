// Checks the observability stack on the kind cluster after the demo: Prometheus scrapes every
// service, the Kafka lag exporter and the gateway, the platform's alerts are loaded and none of
// them fires after a quiet run, Grafana serves the dashboards and Jaeger holds a trace that
// crosses all three services. Everything is reached through the gateway by host name.
import { request } from 'node:http'

const PORT = Number(process.env.GATEWAY_PORT ?? 8088)
const DEADLINE = Date.now() + 180_000
const SERVICES = ['orders', 'inventory', 'payments']
const ALERTS = ['ConsumerLagHigh', 'MessagesDeadLettered', 'OutboxBacklogOld', 'PaymentsStuck', 'EdgeErrorRateHigh']

// *.localhost resolves to this machine in browsers and curl, not necessarily in Node, so the
// request goes to 127.0.0.1 with the host name in the Host header, which is what Envoy routes on.
function get<T>(host: string, path: string): Promise<T> {
  return new Promise((resolve, reject) => {
    const req = request({ host: '127.0.0.1', port: PORT, path, headers: { host } }, (res) => {
      let body = ''
      res.setEncoding('utf8')
      res.on('data', (chunk: string) => (body += chunk))
      res.on('end', () => {
        if (res.statusCode !== 200) return reject(new Error(`${host}${path}: ${res.statusCode} ${body.slice(0, 200)}`))
        try {
          resolve(JSON.parse(body) as T)
        } catch (error) {
          reject(error)
        }
      })
    })
    req.on('error', reject)
    req.setTimeout(10_000, () => req.destroy(new Error(`${host}${path}: timeout`)))
    req.end()
  })
}

interface Target {
  scrapePool: string
  health: string
  labels: Record<string, string>
}
interface Sample {
  metric: Record<string, string>
  value: [number, string]
}
const prometheus = <T>(path: string) => get<{ data: T }>('prometheus.localhost', path).then((r) => r.data)
const query = (expr: string) => prometheus<{ result: Sample[] }>(`/api/v1/query?query=${encodeURIComponent(expr)}`)

async function eventually(name: string, check: () => Promise<string | null>): Promise<void> {
  let last = 'not checked'
  for (;;) {
    try {
      const failure = await check()
      if (failure === null) {
        console.log(`ok    ${name}`)
        return
      }
      last = failure
    } catch (error) {
      last = (error as Error).message
    }
    if (Date.now() > DEADLINE) {
      console.error(`FAIL  ${name}: ${last}`)
      process.exit(1)
    }
    await new Promise((resolve) => setTimeout(resolve, 3000))
  }
}

await eventually('Prometheus scrapes every service pod, the Kafka lag exporter and the gateway', async () => {
  const { activeTargets } = await prometheus<{ activeTargets: Target[] }>('/api/v1/targets?state=active')
  const pool = (name: string) => activeTargets.filter((t) => t.scrapePool.includes(`/observability/${name}/`))
  const services = pool('order-platform')
  for (const service of SERVICES) {
    const pods = services.filter((t) => t.labels.service === service)
    if (pods.length === 0) return `no target for ${service}`
    if (pods.some((t) => t.health !== 'up')) return `${service}: ${pods.map((t) => t.health).join(', ')}`
  }
  for (const name of ['kafka-extra-metrics', 'envoy-proxy']) {
    const targets = pool(name)
    if (targets.length === 0 || targets.some((t) => t.health !== 'up'))
      return `${name}: ${targets.map((t) => t.health).join(', ') || 'no target'}`
  }
  return null
})

await eventually('the platform alerts are loaded', async () => {
  const { groups } = await prometheus<{ groups: { name: string; rules: { name: string }[] }[] }>(
    '/api/v1/rules?type=alert',
  )
  const loaded = groups.find((g) => g.name === 'order-platform')?.rules.map((r) => r.name) ?? []
  const missing = ALERTS.filter((name) => !loaded.includes(name))
  return missing.length ? `missing ${missing.join(', ')}` : null
})

await eventually('the demo shows up in the metrics: finished orders and consumer lag per group', async () => {
  const finished = await query('sum by (status) (eop_orders_finished_total)')
  const statuses = finished.result.map((s) => s.metric.status)
  if (!['CONFIRMED', 'REJECTED', 'CANCELLED'].every((s) => statuses.includes(s)))
    return `finished orders: ${statuses.join(', ') || 'none'}`
  const lag = await query('sum by (consumergroup) (kafka_consumergroup_lag)')
  const groups = lag.result.map((s) => s.metric.consumergroup)
  const missing = SERVICES.filter((g) => !groups.includes(g))
  return missing.length ? `no lag series for ${missing.join(', ')}` : null
})

{
  const firing = await query(`ALERTS{alertstate="firing", alertname=~"${ALERTS.join('|')}"}`)
  if (firing.result.length > 0) {
    console.error(
      `FAIL  no platform alert fires after a quiet run: ${firing.result.map((s) => s.metric.alertname).join(', ')}`,
    )
    process.exit(1)
  }
  console.log('ok    no platform alert fires after a quiet run')
}

await eventually('Grafana serves both dashboards without logging in', async () => {
  const found = await get<{ uid: string }[]>('grafana.localhost', '/api/search?tag=order-platform')
  const uids = found.map((d) => d.uid)
  return ['eop-order-flow', 'eop-kafka-outbox'].every((uid) => uids.includes(uid))
    ? null
    : `found ${uids.join(', ') || 'none'}`
})

await eventually('Jaeger holds a trace of one order across the three services', async () => {
  // Jaeger's v3 query API answers in OTLP: spans grouped by the resource (service) that sent them.
  const now = Date.now()
  const params = new URLSearchParams({
    'query.service_name': 'orders',
    'query.operation_name': 'POST /orders',
    'query.start_time_min': new Date(now - 3_600_000).toISOString(),
    'query.start_time_max': new Date(now + 60_000).toISOString(),
    'query.search_depth': '20',
  })
  const { result } = await get<{
    result: {
      resourceSpans: {
        resource: { attributes: { key: string; value: { stringValue?: string } }[] }
        scopeSpans: { spans: { traceId: string }[] }[]
      }[]
    }
  }>('jaeger.localhost', `/api/v3/traces?${params}`)
  const services = new Map<string, Set<string>>()
  for (const { resource, scopeSpans } of result.resourceSpans) {
    const service = resource.attributes.find((a) => a.key === 'service.name')?.value.stringValue ?? ''
    for (const { spans } of scopeSpans)
      for (const { traceId } of spans) services.set(traceId, (services.get(traceId) ?? new Set()).add(service))
  }
  const crossing = [...services.values()].some((names) => SERVICES.every((s) => names.has(s)))
  return crossing ? null : `${services.size} traces of POST /orders, none crosses all three services`
})
