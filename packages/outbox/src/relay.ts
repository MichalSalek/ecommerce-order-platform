import { Logger } from '@nestjs/common'
import type { Envelope } from '@eop/contracts'
import type { EventPublisher, SqlClient } from '@eop/messaging'
import { metrics } from '@eop/telemetry'

export type RunInTransaction = <R>(fn: (tx: SqlClient) => Promise<R>) => Promise<R>

export interface RelayOptions {
  batchSize?: number
  pollMs?: number
}

interface OutboxRow {
  seq: bigint
  topic: string
  payload: Envelope
}

// Arbitrary constant shared by every instance of a service: the transaction-scoped advisory lock
// lets exactly one relay per database publish at a time, in insert order. Events of one order are
// written by transactions that follow each other, so they leave in the order they happened. Several
// relays with SKIP LOCKED would be faster but could publish two events of one order out of order.
const RELAY_LOCK = 72_401

export class OutboxRelay {
  private readonly logger = new Logger(OutboxRelay.name)
  private readonly batchSize: number
  private readonly pollMs: number
  private timer: NodeJS.Timeout | undefined
  private running: Promise<void> | undefined
  private stopped = true

  constructor(
    private readonly transaction: RunInTransaction,
    private readonly publisher: EventPublisher,
    options: RelayOptions = {},
  ) {
    this.batchSize = options.batchSize ?? 100
    this.pollMs = options.pollMs ?? 100
  }

  // Publishes one batch and marks it sent in the same transaction. If the process dies after the
  // broker accepted the batch but before the commit, the batch is published again on restart:
  // at-least-once, and the consumers' inbox absorbs the duplicate.
  async relayOnce(): Promise<number> {
    const runs = await this.transaction(async (tx) => {
      const [lock] = await tx.$queryRaw<
        { locked: boolean }[]
      >`SELECT pg_try_advisory_xact_lock(${RELAY_LOCK}) AS locked`
      if (!lock?.locked) return []
      const rows = await tx.$queryRaw<OutboxRow[]>`
        SELECT seq, topic, payload FROM outbox_event WHERE published_at IS NULL ORDER BY seq LIMIT ${this.batchSize}`
      if (rows.length === 0) return []
      const runs = consecutiveByTopic(rows)
      for (const run of runs) {
        await this.publisher.publish(run.topic, run.events)
      }
      const seqs = rows.map((r) => r.seq)
      await tx.$executeRaw`UPDATE outbox_event SET published_at = now() WHERE seq = ANY(${seqs})`
      return runs
    })
    for (const run of runs) metrics.outboxPublished.inc({ topic: run.topic }, run.events.length)
    return runs.reduce((sum, run) => sum + run.events.length, 0)
  }

  start(): void {
    this.stopped = false
    const tick = async () => {
      if (this.stopped) return
      let published = 0
      try {
        published = await this.relayOnce()
      } catch (error) {
        this.logger.error(`relay failed: ${String(error)}`)
      }
      if (!this.stopped) this.timer = setTimeout(() => void (this.running = tick()), published > 0 ? 0 : this.pollMs)
    }
    this.running = tick()
  }

  async stop(): Promise<void> {
    this.stopped = true
    if (this.timer) clearTimeout(this.timer)
    await this.running
  }
}

function consecutiveByTopic(rows: OutboxRow[]): { topic: string; events: Envelope[] }[] {
  const runs: { topic: string; events: Envelope[] }[] = []
  for (const row of rows) {
    const last = runs.at(-1)
    if (last && last.topic === row.topic) last.events.push(row.payload)
    else runs.push({ topic: row.topic, events: [row.payload] })
  }
  return runs
}
