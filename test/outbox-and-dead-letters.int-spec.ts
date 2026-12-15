import { randomUUID } from 'node:crypto'
import { type AnyEnvelope, createEvent, dlqTopic, type Envelope } from '@eop/contracts'
import { claimInbox, createKafka, EventConsumer, ensureTopics, type Kafka, KafkaEventPublisher } from '@eop/messaging'
import { appendToOutbox, OutboxRelay, prune } from '@eop/outbox'
import { afterAll, beforeAll, describe, expect, it } from 'vitest'
import { createDb, type Db, inTransaction } from '../apps/orders/src/db.js'
import { eventually, startKafka, startPostgres, type TestKafka, type TestPostgres } from './support/containers.js'
import { readTopic } from './support/kafka.js'

describe('outbox relay and dead letters', () => {
  let pg: TestPostgres
  let kafkaContainer: TestKafka
  let kafka: Kafka
  let db: Db

  beforeAll(async () => {
    ;[pg, kafkaContainer] = await Promise.all([startPostgres(), startKafka()])
    kafka = createKafka('test', kafkaContainer.brokers)
    await ensureTopics(
      kafka,
      ['relay.test', 'relay.pair.test', 'poison.test', dlqTopic('poison.test'), 'outage.test', dlqTopic('outage.test')],
      1,
    )
    db = createDb(pg.url('orders'))
  })

  afterAll(async () => {
    await db?.$disconnect()
    await Promise.all([pg?.container.stop(), kafkaContainer?.container.stop()])
  })

  it('publishes again after a crash between publish and commit, and the inbox absorbs the copy', async () => {
    const events = [randomUUID(), randomUUID()].map((orderId) => createEvent('OrderConfirmed@1', 'orders', { orderId }))
    await inTransaction(db)((tx) => appendToOutbox(tx, 'relay.test', events))

    const publisher = new KafkaEventPublisher(kafka)
    let crash = true
    const crashingPublisher = {
      async publish(topic: string, batch: readonly Envelope[]) {
        await publisher.publish(topic, batch)
        if (crash) {
          crash = false
          throw new Error('process killed after the broker accepted the batch')
        }
      },
    }
    const relay = new OutboxRelay(inTransaction(db), crashingPublisher)
    await expect(relay.relayOnce()).rejects.toThrow('process killed')
    expect(await db.outboxEvent.count({ where: { publishedAt: null } })).toBe(2)
    expect(await relay.relayOnce()).toBe(2)
    expect(await relay.relayOnce()).toBe(0)
    await publisher.disconnect()

    const received = await readTopic(kafka, 'relay.test', 4)
    const ids = received.map((m) => (JSON.parse(m.value) as Envelope).id)
    expect(ids.sort()).toEqual([...events.map((e) => e.id), ...events.map((e) => e.id)].sort())

    let effects = 0
    for (const id of ids) {
      await inTransaction(db)(async (tx) => {
        if (await claimInbox(tx, 'test-consumer', id)) effects++
      })
    }
    expect(effects).toBe(2)
  })

  it('keeps insert order when two relay instances poll the same database', async () => {
    const orderId = randomUUID()
    const events = Array.from({ length: 30 }, () => createEvent('OrderConfirmed@1', 'orders', { orderId }))
    for (const event of events) await inTransaction(db)((tx) => appendToOutbox(tx, 'relay.pair.test', [event]))

    // Two instances, each with its own producer, as two pods would have.
    const publishers = [new KafkaEventPublisher(kafka), new KafkaEventPublisher(kafka)]
    const relays = publishers.map((publisher) => new OutboxRelay(inTransaction(db), publisher, { batchSize: 4 }))
    let published = 0
    while ((await db.outboxEvent.count({ where: { topic: 'relay.pair.test', publishedAt: null } })) > 0) {
      const counts = await Promise.all(relays.map((relay) => relay.relayOnce()))
      published += counts.reduce((a, b) => a + b, 0)
    }
    await Promise.all(publishers.map((publisher) => publisher.disconnect()))

    expect(published).toBe(30)
    const received = await readTopic(kafka, 'relay.pair.test', 30)
    expect(received.map((m) => (JSON.parse(m.value) as Envelope).id)).toEqual(events.map((e) => e.id))
  })

  it('sends a failing message to the dead-letter topic after the last attempt, and garbage at once', async () => {
    const publisher = new KafkaEventPublisher(kafka)
    const event = createEvent('OrderConfirmed@1', 'orders', { orderId: randomUUID() })
    await publisher.publish('poison.test', [event])
    await publisher.disconnect()
    const raw = kafka.producer()
    await raw.connect()
    await raw.send({ topic: 'poison.test', messages: [{ key: 'x', value: '{not json' }] })
    await raw.disconnect()

    let calls = 0
    const consumer = new EventConsumer(
      kafka,
      { groupId: 'poison-test', topics: ['poison.test'], maxAttempts: 3, backoffMs: 10 },
      async () => {
        calls++
        throw new Error('downstream is down')
      },
    )
    await consumer.start()
    const dead = await readTopic(kafka, dlqTopic('poison.test'), 2)
    await consumer.stop()

    expect(calls).toBe(3)
    const byAttempts = Object.fromEntries(dead.map((m) => [m.headers['dlq-attempts'], m]))
    expect(byAttempts['3']?.headers['dlq-error']).toContain('downstream is down')
    expect(byAttempts['1']?.headers['dlq-error']).toContain('not JSON')
    expect(byAttempts['1']?.headers['dlq-source']).toMatch(/^poison\.test\/0\/\d+$/)
  })

  it('keeps the other partitions and a rebalance moving while a message waits for its retry', async () => {
    await ensureTopics(kafka, ['stall.test'], 2)
    const orderId = randomUUID()
    const stuck = createEvent('OrderConfirmed@1', 'orders', { orderId })
    const behindStuck = createEvent('OrderConfirmed@1', 'orders', { orderId })
    const other = createEvent('OrderConfirmed@1', 'orders', { orderId: randomUUID() })
    const raw = kafka.producer()
    await raw.connect()
    const send = (partition: number, event: Envelope) =>
      raw.send({ topic: 'stall.test', messages: [{ partition, key: event.key, value: JSON.stringify(event) }] })

    let outage = true
    let stuckCalls = 0
    const handled: string[] = []
    const handler = async (event: AnyEnvelope) => {
      if (event.id === stuck.id && outage) {
        stuckCalls++
        throw Object.assign(new Error("Can't reach database server"), { code: 'P1001' })
      }
      handled.push(event.id)
    }
    const options = { groupId: 'stall-test', topics: ['stall.test'], backoffMs: 50 }
    const first = new EventConsumer(kafka, options, handler)
    const second = new EventConsumer(kafka, options, handler)
    try {
      await first.start()
      await send(0, stuck)
      await send(0, behindStuck)
      await eventually(
        async () => stuckCalls,
        (calls) => calls >= 2,
      )
      // Sent once the client has nothing buffered: a handler retrying in place would keep the
      // client from fetching it, and from answering the rebalance below.
      await send(1, other)
      await eventually(
        async () => handled,
        (ids) => ids.includes(other.id),
        15_000,
      )
      await second.start()
      await eventually(async () => second.ready, Boolean, 15_000)
      outage = false
      await eventually(
        async () => handled,
        (ids) => ids.includes(behindStuck.id),
      )
    } finally {
      await raw.disconnect()
      await Promise.all([first.stop(), second.stop()])
    }
    expect(handled.indexOf(stuck.id)).toBeGreaterThanOrEqual(0)
    expect(handled.indexOf(stuck.id)).toBeLessThan(handled.indexOf(behindStuck.id))
  })

  it('keeps retrying past the last attempt while the database is unreachable', async () => {
    const publisher = new KafkaEventPublisher(kafka)
    const event = createEvent('OrderConfirmed@1', 'orders', { orderId: randomUUID() })
    await publisher.publish('outage.test', [event])
    await publisher.disconnect()

    let calls = 0
    const handled: string[] = []
    const consumer = new EventConsumer(
      kafka,
      { groupId: 'outage-test', topics: ['outage.test'], maxAttempts: 2, backoffMs: 10 },
      async (received) => {
        // Prisma's shape for a database that does not answer, then one permanent failure: it
        // must not be dead-lettered at once because the outage used up the attempts.
        if (++calls <= 5) throw Object.assign(new Error("Can't reach database server"), { code: 'P1001' })
        if (calls === 6) throw new Error('constraint violated')
        handled.push(received.id)
      },
    )
    await consumer.start()
    await eventually(
      async () => handled,
      (ids) => ids.length === 1,
    )
    await consumer.stop()

    expect(handled).toEqual([event.id])
    expect(calls).toBe(7)
    const admin = kafka.admin()
    await admin.connect()
    const offsets = await admin.fetchTopicOffsets(dlqTopic('outage.test'))
    await admin.disconnect()
    expect(offsets.every((p) => p.high === '0')).toBe(true)
  })
  it('prunes published events after an hour and inbox rows once Kafka can no longer redeliver them', async () => {
    const [old, recent, unpublished] = [1, 2, 3].map(() =>
      createEvent('OrderConfirmed@1', 'orders', { orderId: randomUUID() }),
    ) as [Envelope, Envelope, Envelope]
    await inTransaction(db)((tx) => appendToOutbox(tx, 'prune.test', [old, recent, unpublished]))
    await db.$executeRaw`UPDATE outbox_event SET published_at = now() - interval '2 hours' WHERE id = ${old.id}::uuid`
    await db.$executeRaw`UPDATE outbox_event SET published_at = now() - interval '10 minutes' WHERE id = ${recent.id}::uuid`
    await db.$executeRaw`UPDATE outbox_event SET created_at = now() - interval '2 hours' WHERE id = ${unpublished.id}::uuid`
    const [forgotten, redeliverable] = [randomUUID(), randomUUID()]
    await db.$executeRaw`
      INSERT INTO inbox_message (consumer, message_id, processed_at)
      VALUES ('prune-test', ${forgotten}::uuid, now() - interval '10 days'),
             ('prune-test', ${redeliverable}::uuid, now() - interval '8 days')`

    expect(await prune(inTransaction(db))).toEqual({ outbox: 1, inbox: 1 })
    const kept = await db.outboxEvent.findMany({ where: { topic: 'prune.test' } })
    expect(kept.map((row) => row.id).sort()).toEqual([recent.id, unpublished.id].sort())
    const inbox = await db.inboxMessage.findMany({ where: { consumer: 'prune-test' } })
    expect(inbox.map((row) => row.messageId)).toEqual([redeliverable])
  })
})
