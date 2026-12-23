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

const running = new Set<OutboxRelay>()

// Call it after a commit that wrote an event: the relays of this process look at the table at once
// instead of after their pause. A relay in another instance may hold the lock at that moment, and a
// process may die right after the commit, so the polling stays; this only makes the common case fast.
export function wakeRelays(): void {
  for (const relay of running) relay.wake()
}

export class OutboxRelay {
  private readonly logger = new Logger(OutboxRelay.name)
  private readonly batchSize: number
  private readonly pollMs: number
  private loop: Promise<void> | undefined
  private stopped = true
  private woken = false
  private endPause: (() => void) | undefined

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
    running.add(this)
    this.loop = this.run()
  }

  wake(): void {
    this.woken = true
    this.endPause?.()
  }

  async stop(): Promise<void> {
    this.stopped = true
    running.delete(this)
    this.endPause?.()
    await this.loop
  }

  // Without a pause while there is something to publish. A wake-up during a poll counts too: that
  // poll may have read the table before the commit.
  private async run(): Promise<void> {
    while (!this.stopped) {
      this.woken = false
      try {
        if ((await this.relayOnce()) > 0 || this.woken) continue
      } catch (error) {
        this.logger.error(`relay failed: ${String(error)}`)
        // With the broker or the database away, every new event would otherwise start the next attempt.
        await this.pause(false)
        continue
      }
      await this.pause(true)
    }
  }

  private async pause(untilWoken: boolean): Promise<void> {
    if (this.stopped) return
    await new Promise<void>((resolve) => {
      const timer = setTimeout(resolve, this.pollMs)
      this.endPause = () => {
        if (!untilWoken && !this.stopped) return
        clearTimeout(timer)
        resolve()
      }
    })
    this.endPause = undefined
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
