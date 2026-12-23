import { setTimeout as pause } from 'node:timers/promises'
import { createEvent, type Envelope } from '@eop/contracts'
import type { SqlClient } from '@eop/messaging'
import { afterEach, describe, expect, it } from 'vitest'
import { appendToOutbox, wakingRelays } from './outbox.js'
import { OutboxRelay, type RunInTransaction } from './relay.js'

// A table in memory behind the three statements of the relay and the one of appendToOutbox.
function fakeDatabase() {
  const waiting: { seq: bigint; topic: string; payload: Envelope }[] = []
  let polls = 0
  let next = 1n
  const transaction: RunInTransaction = async (fn) => {
    const added: typeof waiting = []
    const tx = {
      $queryRaw: async (sql: TemplateStringsArray) => {
        if (sql[0]!.includes('advisory')) return [{ locked: true }]
        polls++
        return [...waiting]
      },
      $executeRaw: async (sql: TemplateStringsArray, ...values: unknown[]) => {
        if (sql[0]!.includes('INSERT'))
          added.push({ seq: next++, topic: values[1] as string, payload: JSON.parse(values[2] as string) as Envelope })
        else
          for (const seq of values[0] as bigint[])
            waiting.splice(
              waiting.findIndex((row) => row.seq === seq),
              1,
            )
        return 1
      },
    } as unknown as SqlClient
    const result = await fn(tx)
    waiting.push(...added)
    return result
  }
  return { transaction, polls: () => polls }
}

const event = () => createEvent('OrderConfirmed@1', 'orders', { orderId: crypto.randomUUID() })

describe('OutboxRelay', () => {
  let relay: OutboxRelay | undefined
  afterEach(() => relay?.stop())

  async function idleRelay(publish: (events: readonly Envelope[]) => Promise<void>, pollMs: number) {
    const db = fakeDatabase()
    relay = new OutboxRelay(db.transaction, { publish: (_topic, events) => publish(events) }, { pollMs })
    relay.start()
    await pause(20)
    return { run: wakingRelays(db.transaction), polls: db.polls }
  }

  it('publishes a committed event at once, not after the pause between polls', async () => {
    const published = Promise.withResolvers<readonly Envelope[]>()
    const { run } = await idleRelay(async (events) => published.resolve(events), 60_000)
    const sent = event()
    await run((tx) => appendToOutbox(tx, 'orders', [sent]))
    expect((await published.promise).map((e) => e.id)).toEqual([sent.id])
  })

  it('looks again when an event is committed while it is publishing', async () => {
    const publishing = Promise.withResolvers<void>()
    const accepted = Promise.withResolvers<void>()
    const sent: string[] = []
    const { run } = await idleRelay(async (events) => {
      sent.push(...events.map((e) => e.id))
      publishing.resolve()
      await accepted.promise
    }, 60_000)
    const [first, second] = [event(), event()]
    await run((tx) => appendToOutbox(tx, 'orders', [first]))
    await publishing.promise
    await run((tx) => appendToOutbox(tx, 'orders', [second]))
    accepted.resolve()
    await expect.poll(() => sent).toEqual([first.id, second.id])
  })

  it('looks again when an event is committed during a poll that finds nothing', async () => {
    const db = fakeDatabase()
    const reading = Promise.withResolvers<void>()
    const read = Promise.withResolvers<void>()
    let slow = true
    const published = Promise.withResolvers<readonly Envelope[]>()
    relay = new OutboxRelay(
      (fn) =>
        db.transaction(async (tx) => {
          const result = await fn(tx)
          if (slow) {
            slow = false
            reading.resolve()
            await read.promise
          }
          return result
        }),
      { publish: async (_topic, events) => published.resolve(events) },
      { pollMs: 60_000 },
    )
    relay.start()
    await reading.promise
    const sent = event()
    await wakingRelays(db.transaction)((tx) => appendToOutbox(tx, 'orders', [sent]))
    read.resolve()
    expect((await published.promise).map((e) => e.id)).toEqual([sent.id])
  })

  it('sleeps on when a transaction rolls back or writes no event', async () => {
    const { run, polls } = await idleRelay(async () => {}, 60_000)
    await expect(
      run(async (tx) => {
        await appendToOutbox(tx, 'orders', [event()])
        throw new Error('rolled back')
      }),
    ).rejects.toThrow('rolled back')
    await run(async () => {})
    await pause(20)
    expect(polls()).toBe(1)
  })

  it('keeps its pause between attempts while the broker is away', async () => {
    let attempts = 0
    const { run } = await idleRelay(async () => {
      attempts++
      throw new Error('no broker')
    }, 60_000)
    for (let n = 0; n < 20; n++) {
      await run((tx) => appendToOutbox(tx, 'orders', [event()]))
      await pause(5)
    }
    expect(attempts).toBe(1)
  })

  it('stops during the pause without waiting for its end', async () => {
    await idleRelay(async () => {}, 60_000)
    await relay!.stop()
  })
})
