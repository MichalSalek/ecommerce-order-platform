import { Logger } from '@nestjs/common'
import { ALL_TOPICS, dlqTopic } from '@eop/contracts'
import { createKafka, EventConsumer, type EventHandler, ensureTopics, KafkaEventPublisher } from '@eop/messaging'
import { OutboxRelay, type RunInTransaction } from './relay.js'

export interface RuntimeOptions {
  service: string
  brokers: string[]
  createTopics: boolean
  transaction: RunInTransaction
  consume: { groupId: string; topics: string[]; handler: EventHandler; maxAttempts?: number; backoffMs?: number }
  jobs?: { name: string; everyMs: number; run: () => Promise<unknown> }[]
}

// Everything that moves events in and out of one service: the outbox relay, the consumer and the
// periodic jobs. Stopping happens in reverse: no new messages first, then the jobs, then the relay
// flushes what was already committed, so a rolling restart loses nothing.
export class EventRuntime {
  private readonly logger: Logger
  private readonly publisher: KafkaEventPublisher
  private readonly relay: OutboxRelay
  private readonly consumer: EventConsumer
  private readonly kafka
  private readonly timers: NodeJS.Timeout[] = []
  private readonly inFlight = new Set<Promise<unknown>>()
  private stopping = false

  constructor(private readonly options: RuntimeOptions) {
    this.logger = new Logger(`EventRuntime:${options.service}`)
    this.kafka = createKafka(options.service, options.brokers)
    this.publisher = new KafkaEventPublisher(this.kafka)
    this.relay = new OutboxRelay(options.transaction, this.publisher)
    this.consumer = new EventConsumer(this.kafka, options.consume, options.consume.handler)
  }

  get ready(): boolean {
    return this.consumer.ready
  }

  async start(): Promise<void> {
    if (this.options.createTopics) {
      await ensureTopics(this.kafka, [...ALL_TOPICS, ...ALL_TOPICS.map(dlqTopic)])
    }
    await this.publisher.connect()
    this.relay.start()
    await this.consumer.start()
    for (const job of this.options.jobs ?? []) {
      this.timers.push(setInterval(() => this.runJob(job.name, job.run), job.everyMs))
    }
  }

  private runJob(name: string, run: () => Promise<unknown>): void {
    if (this.stopping) return
    const done = run()
      .catch((error: unknown) => this.logger.error(`${name} failed: ${String(error)}`))
      .finally(() => this.inFlight.delete(done))
    this.inFlight.add(done)
  }

  async stop(): Promise<void> {
    this.stopping = true
    await this.consumer.stop()
    for (const timer of this.timers) clearInterval(timer)
    await Promise.all(this.inFlight)
    await this.relay.stop()
    await this.relay.relayOnce().catch(() => 0)
    await this.publisher.disconnect()
  }
}
