import type { IncomingMessage, ServerResponse } from 'node:http'
import type { INestApplication } from '@nestjs/common'
import { context, propagation, ROOT_CONTEXT, SpanKind, SpanStatusCode, trace } from '@opentelemetry/api'
import { metrics, registry, secondsSince } from './metrics.js'
import { traceIdOf, tracer } from './tracing.js'

export type HttpRequest = IncomingMessage & { route?: { path?: unknown }; baseUrl?: string }

// Probes and scrapes would bury the business requests in the trace view; they are still counted.
const UNTRACED = new Set(['/health', '/health/live', '/metrics'])

// The route template ("/orders/:id"), never the raw URL: one label value per order id would make
// the metric grow without bound.
export function routeOf(req: HttpRequest): string {
  return typeof req.route?.path === 'string' ? `${req.baseUrl ?? ''}${req.route.path}` : 'unmatched'
}

// A server span per request, continued from an incoming traceparent header, and the request
// duration by route. The trace id goes back in X-Trace-Id, so a client can look its request up.
export function httpTelemetry() {
  return (req: HttpRequest, res: ServerResponse, next: () => void): void => {
    const started = performance.now()
    const method = req.method ?? 'GET'
    const path = (req.url ?? '/').split('?')[0] ?? '/'
    const span = UNTRACED.has(path)
      ? undefined
      : tracer.startSpan(
          method,
          { kind: SpanKind.SERVER, attributes: { 'http.request.method': method, 'url.path': path } },
          propagation.extract(ROOT_CONTEXT, req.headers),
        )
    res.once('close', () => {
      const route = routeOf(req)
      const status = res.writableFinished ? res.statusCode : 499
      metrics.httpDuration.observe({ method, route, status_code: String(status) }, secondsSince(started))
      if (!span) return
      span.updateName(`${method} ${route}`)
      span.setAttributes({ 'http.route': route, 'http.response.status_code': status })
      if (status >= 500) span.setStatus({ code: SpanStatusCode.ERROR })
      span.end()
    })
    if (!span) return next()
    const traceId = traceIdOf(span)
    if (traceId) res.setHeader('x-trace-id', traceId)
    const active = trace.setSpan(context.active(), span)
    // The body arrives in stream events after this function returns; binding the emitters keeps
    // the handler that runs on them inside this span.
    context.bind(active, req)
    context.bind(active, res)
    context.with(active, next)
  }
}

// Installs the middleware and GET /metrics before Nest registers its own routes and body
// parsers, so both see every request. /metrics stays out of the OpenAPI document.
export function installTelemetry(app: INestApplication): void {
  app.use(httpTelemetry())
  app.getHttpAdapter().get('/metrics', (_req: unknown, res: ServerResponse) => {
    void registry.metrics().then(
      (body) => {
        res.setHeader('content-type', registry.contentType)
        res.end(body)
      },
      (error: unknown) => {
        res.statusCode = 500
        res.end(String(error))
      },
    )
  })
}
