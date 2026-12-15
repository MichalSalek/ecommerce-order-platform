import {
  type Attributes,
  type Context,
  context,
  propagation,
  ROOT_CONTEXT,
  type Span,
  SpanKind,
  SpanStatusCode,
  trace,
} from '@opentelemetry/api'
import { AsyncLocalStorageContextManager } from '@opentelemetry/context-async-hooks'
import { W3CTraceContextPropagator } from '@opentelemetry/core'
import { OTLPTraceExporter } from '@opentelemetry/exporter-trace-otlp-http'
import { resourceFromAttributes } from '@opentelemetry/resources'
import {
  BatchSpanProcessor,
  ParentBasedSampler,
  type SpanProcessor,
  TraceIdRatioBasedSampler,
  TracerProvider,
} from '@opentelemetry/sdk-trace'
import { PrismaInstrumentation } from '@prisma/instrumentation'

export { SpanKind }

// Until startTracing() registers a provider, the API is a no-op: no spans, no trace context in
// events, nothing to pay for.
export const tracer = trace.getTracer('eop')

// Spans leave in batches; a short delay keeps what a stopping pod has not sent yet small, since it
// gets at least five seconds (preStop) before it is killed.
const EXPORT_DELAY_MS = 1_000

// Registers a tracer provider for this process. Without processors of its own (tests pass an
// in-memory one), it exports over OTLP/HTTP only when OTEL_EXPORTER_OTLP_ENDPOINT is set; the
// exporter reads that variable itself. Returns a function that flushes and shuts the provider down.
export function startTracing(service: string, processors?: SpanProcessor[]): () => Promise<void> {
  const spanProcessors =
    processors ??
    (process.env.OTEL_EXPORTER_OTLP_ENDPOINT
      ? [new BatchSpanProcessor({ exporter: new OTLPTraceExporter(), scheduledDelayMillis: EXPORT_DELAY_MS })]
      : [])
  if (spanProcessors.length === 0) return async () => {}
  // The share of new traces to keep, OTEL_TRACES_SAMPLER_ARG as in the SDK's own configuration
  // (default all). A trace continued from a caller or an event follows the caller's decision, so
  // a kept order keeps every span of every service.
  const ratio = Number(process.env.OTEL_TRACES_SAMPLER_ARG ?? '1')
  const provider = new TracerProvider({
    resource: resourceFromAttributes({ 'service.name': service }),
    sampler: new ParentBasedSampler({ root: new TraceIdRatioBasedSampler(Number.isFinite(ratio) ? ratio : 1) }),
    spanProcessors,
  })
  context.setGlobalContextManager(new AsyncLocalStorageContextManager().enable())
  propagation.setGlobalPropagator(new W3CTraceContextPropagator())
  trace.setGlobalTracerProvider(provider)
  // Prisma reads a global hook, so this needs no module patching. Query compilation and
  // serialisation add nothing to a trace of a business flow.
  new PrismaInstrumentation({ ignoreSpanTypes: ['prisma:client:compile', 'prisma:client:serialize'] })
  return () => provider.shutdown()
}

// The W3C traceparent of the active span, to store with work that continues elsewhere: an outbox
// event, a payment the worker settles later, an order the timeout job may cancel.
export function currentTraceparent(): string | undefined {
  return traceparentOf(context.active())
}

export function traceparentOf(ctx: Context): string | undefined {
  const carrier: Record<string, string> = {}
  propagation.inject(ctx, carrier)
  return carrier.traceparent
}

export function traceparentOfSpan(span: Span): string | undefined {
  return traceparentOf(trace.setSpan(ROOT_CONTEXT, span))
}

export function contextOf(traceparent: string | null | undefined): Context {
  return traceparent ? propagation.extract(ROOT_CONTEXT, { traceparent }) : ROOT_CONTEXT
}

export function traceIdOf(span: Span): string | undefined {
  const spanContext = span.spanContext()
  return trace.isSpanContextValid(spanContext) ? spanContext.traceId : undefined
}

export function failSpan(span: Span, error: unknown): void {
  span.recordException(error instanceof Error ? error : new Error(String(error)))
  span.setStatus({ code: SpanStatusCode.ERROR, message: String(error) })
}

export interface InSpanOptions {
  kind?: SpanKind
  attributes?: Attributes
  // The parent; the active context when omitted.
  parent?: Context
}

// Runs fn in a new span that is active for everything fn awaits, so database spans and the
// traceparent of events written by fn hang under it.
export async function inSpan<T>(name: string, options: InSpanOptions, fn: (span: Span) => Promise<T>): Promise<T> {
  const parent = options.parent ?? context.active()
  const span = tracer.startSpan(
    name,
    { kind: options.kind ?? SpanKind.INTERNAL, attributes: options.attributes },
    parent,
  )
  try {
    return await context.with(trace.setSpan(parent, span), () => fn(span))
  } catch (error) {
    failSpan(span, error)
    throw error
  } finally {
    span.end()
  }
}
