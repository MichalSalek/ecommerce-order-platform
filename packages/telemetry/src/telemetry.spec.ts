import { once } from 'node:events'
import { createServer } from 'node:http'
import type { AddressInfo } from 'node:net'
import { InMemorySpanExporter, SimpleSpanProcessor } from '@opentelemetry/sdk-trace'
import { afterAll, describe, expect, it } from 'vitest'
import { contextOf, currentTraceparent, httpTelemetry, inSpan, registry, routeOf, startTracing } from './index.js'

const spans = new InMemorySpanExporter()
const stopTracing = startTracing('telemetry-test', [new SimpleSpanProcessor({ exporter: spans })])
afterAll(() => stopTracing())

const traceIdOf = (traceparent: string | undefined) => traceparent?.split('-')[1]

describe('trace context', () => {
  it('hands the active span to work that continues elsewhere, and picks it up there', async () => {
    const stored = await inSpan('write', {}, async () => currentTraceparent())
    expect(stored).toMatch(/^00-[0-9a-f]{32}-[0-9a-f]{16}-01$/)
    const continued = await inSpan('continue', { parent: contextOf(stored) }, async () => currentTraceparent())
    expect(traceIdOf(continued)).toBe(traceIdOf(stored))
  })

  it('starts a new trace from a missing or malformed traceparent', async () => {
    const fromNothing = await inSpan('a', { parent: contextOf(undefined) }, async () => currentTraceparent())
    const fromGarbage = await inSpan('b', { parent: contextOf('not-a-traceparent') }, async () => currentTraceparent())
    expect(traceIdOf(fromNothing)).not.toBe(traceIdOf(fromGarbage))
    expect(fromGarbage).toMatch(/^00-[0-9a-f]{32}-/)
  })

  it('marks the span of a failed call as an error and rethrows', async () => {
    await expect(inSpan('failing', {}, async () => Promise.reject(new Error('boom')))).rejects.toThrow('boom')
    const failed = spans.getFinishedSpans().find((span) => span.name === 'failing')
    expect(failed?.status.code).toBe(2)
  })
})

describe('HTTP telemetry', () => {
  it('names routes by their template and never by the raw URL', () => {
    expect(routeOf(Object.assign({} as never, { route: { path: '/orders/:id' }, baseUrl: '' }))).toBe('/orders/:id')
    expect(routeOf({} as never)).toBe('unmatched')
  })

  it('continues the caller trace, answers with its id and counts the request', async () => {
    const middleware = httpTelemetry()
    const server = createServer((req, res) =>
      middleware(req, res, () => {
        res.statusCode = req.url === '/health' ? 200 : 201
        res.end()
      }),
    )
    server.listen(0, '127.0.0.1')
    await once(server, 'listening')
    const base = `http://127.0.0.1:${(server.address() as AddressInfo).port}`
    try {
      const traceId = '4bf92f3577b34da6a3ce929d0e0e4736'
      const placed = await fetch(`${base}/orders`, {
        method: 'POST',
        headers: { traceparent: `00-${traceId}-00f067aa0ba902b7-01` },
      })
      expect(placed.headers.get('x-trace-id')).toBe(traceId)
      const probe = await fetch(`${base}/health`)
      expect(probe.headers.get('x-trace-id')).toBeNull()
      await new Promise((resolve) => setTimeout(resolve, 50))
      expect(
        spans.getFinishedSpans().some((s) => s.name === 'POST unmatched' && s.spanContext().traceId === traceId),
      ).toBe(true)
      const text = await registry.metrics()
      expect(text).toMatch(
        /http_server_request_duration_seconds_count\{method="POST",route="unmatched",status_code="201"\} 1/,
      )
      expect(text).toMatch(
        /http_server_request_duration_seconds_count\{method="GET",route="unmatched",status_code="200"\} 1/,
      )
    } finally {
      server.close()
    }
  })
})
