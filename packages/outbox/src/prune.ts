import { TOPIC_RETENTION_MS, TOPIC_SEGMENT_MS } from '@eop/contracts'
import type { RunInTransaction } from './relay.js'

// Not the relay's lock (72401): pruning and publishing never wait for each other.
const PRUNE_LOCK = 72_402
const BATCH = 5_000
const MAX_BATCHES = 20

// Published events are kept for an hour to look at, then deleted. Inbox rows have to outlive every
// copy Kafka can still deliver (see TOPIC_RETENTION_MS), with a day to spare.
export const OUTBOX_KEEP_MS = 60 * 60 * 1000
export const INBOX_KEEP_MS = TOPIC_RETENTION_MS + TOPIC_SEGMENT_MS + 24 * 60 * 60 * 1000

// Deletes old rows in batches, each in its own short transaction, while another instance is not
// already doing it. Returns how many rows went.
export async function prune(run: RunInTransaction): Promise<{ outbox: number; inbox: number }> {
  const total = { outbox: 0, inbox: 0 }
  for (let batch = 0; batch < MAX_BATCHES; batch++) {
    const deleted = await run(async (tx) => {
      const [lock] = await tx.$queryRaw<{ taken: boolean }[]>`SELECT pg_try_advisory_xact_lock(${PRUNE_LOCK}) AS taken`
      if (!lock?.taken) return null
      const outbox = await tx.$executeRaw`
        DELETE FROM outbox_event WHERE seq IN (
          SELECT seq FROM outbox_event
          WHERE published_at < now() - make_interval(secs => ${OUTBOX_KEEP_MS / 1000})
          ORDER BY seq LIMIT ${BATCH})`
      const inbox = await tx.$executeRaw`
        DELETE FROM inbox_message WHERE (consumer, message_id) IN (
          SELECT consumer, message_id FROM inbox_message
          WHERE processed_at < now() - make_interval(secs => ${INBOX_KEEP_MS / 1000})
          LIMIT ${BATCH})`
      return { outbox, inbox }
    })
    if (!deleted) break
    total.outbox += deleted.outbox
    total.inbox += deleted.inbox
    if (deleted.outbox < BATCH && deleted.inbox < BATCH) break
  }
  return total
}
