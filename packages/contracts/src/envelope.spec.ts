import { readdirSync, readFileSync } from 'node:fs'
import { join } from 'node:path'
import { describe, expect, it } from 'vitest'
import { ContractError, createEvent, eventSchemas, parseEvent } from './index.js'

const FIXTURES = join(import.meta.dirname, '..', 'fixtures')
const orderId = '6f1c1c51-1f0d-4a7a-9d6f-0d7f1c2b3a4e'

describe('event contracts', () => {
  it('round-trips an event through JSON', () => {
    const event = createEvent('OrderCancelled@1', 'orders', { orderId, reason: 'payment_timeout' })
    const parsed = parseEvent(JSON.stringify(event))
    expect(parsed.name).toBe('OrderCancelled@1')
    expect(parsed.key).toBe(orderId)
    expect(parsed.payload).toEqual({ orderId, reason: 'payment_timeout' })
  })

  it('refuses to create an event with an invalid payload', () => {
    expect(() => createEvent('OrderConfirmed@1', 'orders', { orderId: 'not-a-uuid' })).toThrow()
  })

  it('rejects unknown versions and broken payloads as contract errors', () => {
    const event = createEvent('OrderConfirmed@1', 'orders', { orderId })
    expect(() => parseEvent(JSON.stringify({ ...event, version: 9 }))).toThrow(ContractError)
    expect(() => parseEvent(JSON.stringify({ ...event, payload: {} }))).toThrow(ContractError)
    expect(() => parseEvent('{not json')).toThrow(ContractError)
  })

  it('keeps the trace context of an event and drops a malformed one instead of rejecting the event', () => {
    const event = createEvent('OrderConfirmed@1', 'orders', { orderId })
    const traceparent = '00-4bf92f3577b34da6a3ce929d0e0e4736-00f067aa0ba902b7-01'
    expect(parseEvent(JSON.stringify({ ...event, traceparent })).traceparent).toBe(traceparent)
    expect(parseEvent(JSON.stringify({ ...event, traceparent: 42 })).traceparent).toBeUndefined()
  })

  // Stored examples are what older producers wrote. If a schema change makes one of them fail,
  // consumers would send real messages to the dead-letter topic after a deploy.
  it('still reads every stored example of every event version', () => {
    const files = readdirSync(FIXTURES).filter((f) => f.endsWith('.json'))
    expect(files.map((f) => f.replace('.json', '')).sort()).toEqual(Object.keys(eventSchemas).sort())
    for (const file of files) {
      const parsed = parseEvent(readFileSync(join(FIXTURES, file)))
      expect(parsed.name).toBe(file.replace('.json', ''))
    }
  })
})
