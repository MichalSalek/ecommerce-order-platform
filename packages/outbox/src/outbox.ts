import type { Envelope } from '@eop/contracts'
import type { SqlClient } from '@eop/messaging'
import { currentTraceparent } from '@eop/telemetry'

// Called inside the transaction that changes the business state. Either both the state change and
// the event are committed, or neither is; there is no window where the database says "confirmed"
// and no event will ever be sent.
// The event also carries the trace context of the caller, so the relay, which publishes it later
// from its own loop, can continue the same trace.
export async function appendToOutbox(tx: SqlClient, topic: string, events: readonly Envelope[]): Promise<void> {
  const traceparent = currentTraceparent()
  for (const event of events) {
    const stored = traceparent ? { ...event, traceparent } : event
    await tx.$executeRaw`
      INSERT INTO outbox_event (id, topic, payload) VALUES (${event.id}::uuid, ${topic}, ${JSON.stringify(stored)}::jsonb)`
  }
}
