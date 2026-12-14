import type { Envelope } from '@eop/contracts'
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

  async publish(topic: string, events: readonly Envelope[]): Promise<void> {
    if (events.length === 0) return
    await this.connect()
    await this.producer.send({
      topic,
      messages: events.map((event) => ({
        key: event.key,
        value: JSON.stringify(event),
        headers: { 'event-type': `${event.type}@${event.version}`, 'event-id': event.id },
      })),
    })
  }

  async disconnect(): Promise<void> {
    if (!this.connected) return
    this.connected = false
    await this.producer.disconnect()
  }
}
