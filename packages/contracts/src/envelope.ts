import { randomUUID } from 'node:crypto'
import { z } from 'zod'
import { eventSchemas, type EventName, type PayloadOf } from './events.js'

export const envelopeSchema = z.object({
  id: z.uuid(),
  type: z.string().min(1),
  version: z.number().int().min(1),
  key: z.string().min(1),
  source: z.string().min(1),
  occurredAt: z.iso.datetime(),
  payload: z.unknown(),
  // W3C trace context of the transaction that wrote the event. Optional, and a malformed value is
  // dropped rather than rejected: tracing must never send a message to the dead-letter topic.
  // Consumers of v0.2 strip the unknown field, so old and new versions read each other's events.
  traceparent: z.string().max(256).optional().catch(undefined),
})

export type Envelope<N extends EventName = EventName> = {
  id: string
  type: N extends `${infer T}@${number}` ? T : string
  version: number
  key: string
  source: string
  occurredAt: string
  payload: PayloadOf<N>
  traceparent?: string
}

export type AnyEnvelope = { [N in EventName]: Envelope<N> & { name: N } }[EventName]

export class ContractError extends Error {
  override readonly name = 'ContractError'
}

export function createEvent<N extends EventName>(
  name: N,
  source: string,
  payload: PayloadOf<N>,
  now: Date = new Date(),
): Envelope<N> {
  const [type, version] = name.split('@') as [string, string]
  const parsed = eventSchemas[name].parse(payload) as PayloadOf<N>
  return {
    id: randomUUID(),
    type: type as Envelope<N>['type'],
    version: Number(version),
    key: parsed.orderId,
    source,
    occurredAt: now.toISOString(),
    payload: parsed,
  }
}

// Parses a raw message value. Anything that does not match a known type and version is a
// ContractError, which the consumer sends straight to the dead-letter topic: retrying it cannot help.
export function parseEvent(raw: string | Buffer): AnyEnvelope {
  let json: unknown
  try {
    json = JSON.parse(raw.toString())
  } catch {
    throw new ContractError('message value is not JSON')
  }
  const envelope = envelopeSchema.safeParse(json)
  if (!envelope.success) throw new ContractError(`invalid envelope: ${envelope.error.message}`)
  const name = `${envelope.data.type}@${envelope.data.version}`
  if (!(name in eventSchemas)) throw new ContractError(`unknown event ${name}`)
  const payload = eventSchemas[name as EventName].safeParse(envelope.data.payload)
  if (!payload.success) throw new ContractError(`invalid ${name} payload: ${payload.error.message}`)
  return { ...envelope.data, payload: payload.data, name } as AnyEnvelope
}
