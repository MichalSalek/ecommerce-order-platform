import { Logger } from '@nestjs/common'
import { ALL_TOPICS, dlqTopic } from '@eop/contracts'
import {
  createKafka,
  EventConsumer,
  type EventHandler,
  ensureTopics,
  KafkaEventPublisher,
  type KafkaLogin,
} from '@eop/messaging'
import { metrics } from '@eop/telemetry'
import { prune } from './prune.js'
import { OutboxRelay, type RunInTransaction } from './relay.js'

export interface RuntimeOptions {
  service: string
  brokers: string[]
  login?: KafkaLogin
  createTopics: boolean
  transaction: RunInTransaction
  consume: { groupId: string; topics: string[]; handler: EventHandler; maxAttempts?: number; backoffMs?: number }
  jobs?: { name: string; everyMs: number; run: () => Promise<unknown> }[]
  // Long-running loops of the service, stopped after the consumer and before the outbox flush, so
  // what they write while finishing still leaves with this instance.
  workers?: { start(): void; stop(): Promise<void> }[]
}

const FLUSH_MS = 5_000
const PRUNE_EVERY_MS = 60_000
const MEASURE_EVERY_MS = 5_000

// Everything that moves events in and out of one service: the outbox relay, the consumer, the
// periodic jobs (including pruning of the outbox and the inbox) and the workers. Stopping happens in reverse: no new messages first, then the jobs
// and the workers, then the relay flushes what was already committed. The services call stop() from onApplicationShutdown, which
// Nest runs after the HTTP server has closed, so no request can add to the outbox after the flush.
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
    this.kafka = createKafka(options.service, options.brokers, options.login)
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
    const jobs = [
      ...(this.options.jobs ?? []),
      { name: 'pruning the outbox and the inbox', everyMs: PRUNE_EVERY_MS, run: () => prune(this.options.transaction) },
      { name: 'measuring the outbox', everyMs: MEASURE_EVERY_MS, run: () => measureOutbox(this.options.transaction) },
    ]
    for (const job of jobs) {
      this.timers.push(setInterval(() => this.runJob(job.name, job.run), job.everyMs))
    }
    for (const worker of this.options.workers ?? []) worker.start()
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
    try {
      await this.consumer.stop()
    } catch (error) {
      this.logger.error(`consumer did not stop cleanly: ${String(error)}`)
    }
    for (const timer of this.timers) clearInterval(timer)
    await Promise.all([...this.inFlight, ...(this.options.workers ?? []).map((worker) => worker.stop())])
    await this.relay.stop()
    // Publish what is already committed, batch after batch, while the grace period allows. What is
    // left stays in the table for the next instance: nothing is lost, it only leaves later.
    const deadline = Date.now() + FLUSH_MS
    try {
      while (Date.now() < deadline && (await this.relay.relayOnce()) > 0);
    } catch (error) {
      this.logger.warn(`outbox flush stopped, the rest is left for the next instance: ${String(error)}`)
    } finally {
      await this.publisher.disconnect()
    }
  }
}

// The backlog the relay has not published yet; the partial index on unpublished rows keeps this cheap.
async function measureOutbox(transaction: RunInTransaction): Promise<void> {
  const [row] = await transaction(
    async (tx) =>
      await tx.$queryRaw<{ pending: number; oldest: number }[]>`
        SELECT count(*)::int AS pending, COALESCE(EXTRACT(EPOCH FROM now() - min(created_at)), 0)::float8 AS oldest
        FROM outbox_event WHERE published_at IS NULL`,
  )
  metrics.outboxPending.set(row?.pending ?? 0)
  metrics.outboxOldest.set(row?.oldest ?? 0)
}
