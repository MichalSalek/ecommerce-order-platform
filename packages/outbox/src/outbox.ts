import type { Envelope } from '@eop/contracts'
import type { SqlClient } from '@eop/messaging'

// Called inside the transaction that changes the business state. Either both the state change and
// the event are committed, or neither is; there is no window where the database says "confirmed"
// and no event will ever be sent.
export async function appendToOutbox(tx: SqlClient, topic: string, events: readonly Envelope[]): Promise<void> {
  for (const event of events) {
    await tx.$executeRaw`
      INSERT INTO outbox_event (id, topic, payload) VALUES (${event.id}::uuid, ${topic}, ${JSON.stringify(event)}::jsonb)`
  }
}
