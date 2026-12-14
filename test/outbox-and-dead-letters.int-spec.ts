import { randomUUID } from 'node:crypto'
import { createEvent, dlqTopic, type Envelope } from '@eop/contracts'
import { claimInbox, createKafka, EventConsumer, ensureTopics, type Kafka, KafkaEventPublisher } from '@eop/messaging'
import { appendToOutbox, OutboxRelay } from '@eop/outbox'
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

    const publisher = new KafkaEventPublisher(kafka)
    const relays = [1, 2].map(() => new OutboxRelay(inTransaction(db), publisher, { batchSize: 4 }))
    let published = 0
    while ((await db.outboxEvent.count({ where: { topic: 'relay.pair.test', publishedAt: null } })) > 0) {
      const counts = await Promise.all(relays.map((relay) => relay.relayOnce()))
      published += counts.reduce((a, b) => a + b, 0)
    }
    await publisher.disconnect()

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
})
