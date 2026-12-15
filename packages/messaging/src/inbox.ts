import { metrics } from '@eop/telemetry'
import type { SqlClient } from './sql.js'

// Kafka delivers at least once: after a crash or a rebalance the same message comes again. Each
// handler first claims the message id in the inbox table, in the same transaction as its effect.
// A second delivery finds the row, the handler does nothing, and the offset moves on.
export async function claimInbox(tx: SqlClient, consumer: string, messageId: string): Promise<boolean> {
  const inserted = await tx.$executeRaw`
    INSERT INTO inbox_message (consumer, message_id) VALUES (${consumer}, ${messageId}::uuid)
    ON CONFLICT DO NOTHING`
  if (inserted !== 1) metrics.inboxDuplicates.inc({ consumer })
  return inserted === 1
}
