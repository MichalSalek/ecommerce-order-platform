import type { Envelope } from '@eop/contracts'
import { contextOf, failSpan, SpanKind, traceparentOfSpan, tracer } from '@eop/telemetry'
import type { Kafka } from './kafka.js'

export interface EventPublisher {
  publish(topic: string, events: readonly Envelope[]): Promise<void>
}

// An idempotent producer: the broker drops a retried batch it has already written, so a network
// retry inside the client cannot duplicate or reorder messages within a partition. It does not
// make the whole system exactly-once; consumers still deduplicate (see inbox.ts).
export class KafkaEventPublisher implements EventPublisher {
  private readonly producer: ReturnType<Kafka['producer']>
  private connected = false

  constructor(kafka: Kafka) {
    this.producer = kafka.producer({ kafkaJS: { idempotent: true, acks: -1 } })
  }

  async connect(): Promise<void> {
    if (this.connected) return
    await this.producer.connect()
    this.connected = true
  }

  // One producer span per event, a child of the trace the event was written in; its context goes
  // in the traceparent header, where the consumer picks the trace up.
  async publish(topic: string, events: readonly Envelope[]): Promise<void> {
    if (events.length === 0) return
    await this.connect()
    const spans = events.map((event) =>
      tracer.startSpan(
        `send ${topic}`,
        {
          kind: SpanKind.PRODUCER,
          attributes: {
            'messaging.system': 'kafka',
            'messaging.operation.type': 'send',
            'messaging.destination.name': topic,
            'messaging.message.id': event.id,
            'messaging.kafka.message.key': event.key,
          },
        },
        contextOf(event.traceparent),
      ),
    )
    try {
      await this.producer.send({
        topic,
        messages: events.map((event, i) => {
          const traceparent = spans[i] && traceparentOfSpan(spans[i])
          return {
            key: event.key,
            value: JSON.stringify(event),
            headers: {
              'event-type': `${event.type}@${event.version}`,
              'event-id': event.id,
              ...(traceparent ? { traceparent } : {}),
            },
          }
        }),
      })
    } catch (error) {
      for (const span of spans) failSpan(span, error)
      throw error
    } finally {
      for (const span of spans) span.end()
    }
  }

  async disconnect(): Promise<void> {
    if (!this.connected) return
    this.connected = false
    await this.producer.disconnect()
  }
}
