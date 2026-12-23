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
          added.push({ seq: 1n, topic: values[1] as string, payload: JSON.parse(values[2] as string) as Envelope })
        else waiting.length = 0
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
    }, 200)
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
