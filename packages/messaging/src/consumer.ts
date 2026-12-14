import { Logger } from '@nestjs/common'
import { type AnyEnvelope, ContractError, dlqTopic, PARTITIONS, parseEvent } from '@eop/contracts'
import kafkaClient from '@confluentinc/kafka-javascript'
import type { Kafka } from './kafka.js'
import { isTransient } from './transient.js'

export type EventHandler = (event: AnyEnvelope) => Promise<void>

export interface ConsumerOptions {
  groupId: string
  topics: readonly string[]
  maxAttempts?: number
  backoffMs?: number
  /** Partitions handled at the same time; the client's default is one for all of them. */
  concurrency?: number
}

const sleep = (ms: number) => new Promise((resolve) => setTimeout(resolve, ms))
const MAX_BACKOFF_MS = 5_000

class Stopping extends Error {}

// Partitions are handled in parallel, messages within one partition one after another. Retries
// happen in place, so a failing or slow message holds back the rest of its partition (and only
// that partition) until it succeeds or goes to the dead-letter topic. That keeps the per-order
// event order intact, at the cost of head-of-line blocking; work that may be slow for long
// (sending e-mail) belongs on a work queue instead. A message that fails maxAttempts times goes
// to the dead-letter topic, except when the error is transient (database or network away): that
// one is retried until it passes or the consumer stops, and then the next owner of the partition
// gets the message again.
export class EventConsumer {
  private readonly logger: Logger
  private readonly consumer: ReturnType<Kafka['consumer']>
  private readonly dlq: ReturnType<Kafka['producer']>
  private readonly maxAttempts: number
  private readonly backoffMs: number
  private assigned = false
  private stopping = false

  constructor(
    kafka: Kafka,
    private readonly options: ConsumerOptions,
    private readonly handler: EventHandler,
  ) {
    this.logger = new Logger(`EventConsumer:${options.groupId}`)
    this.consumer = kafka.consumer({
      kafkaJS: {
        groupId: options.groupId,
        fromBeginning: true,
        autoCommit: true,
        // A crashed member keeps its partitions until the session times out. This client's
        // default of 30 s stalls those partitions far past the order timeout; 10 s shortens the gap.
        sessionTimeout: 10_000,
        heartbeatInterval: 3_000,
      },
      // run() returns before the group has assigned partitions; readiness waits for the first
      // assignment, otherwise a fresh instance takes traffic it cannot answer for seconds.
      rebalance_cb: (error: { code: number }) => {
        if (error.code === kafkaClient.CODES.ERRORS.ERR__ASSIGN_PARTITIONS) this.assigned = true
      },
    })
    this.dlq = kafka.producer({ kafkaJS: { idempotent: true, acks: -1 } })
    this.maxAttempts = options.maxAttempts ?? 5
    this.backoffMs = options.backoffMs ?? 200
  }

  // True from the first assignment until stop(), even when the member got no partitions (more
  // instances than partitions), so a spare instance still counts as ready. It does not follow a
  // later loss of the broker: the client reconnects by itself, and flipping readiness on every
  // rebalance would take the HTTP API out of rotation for nothing.
  get ready(): boolean {
    return this.assigned
  }

  async start(): Promise<void> {
    await this.dlq.connect()
    await this.consumer.connect()
    await this.consumer.subscribe({ topics: [...this.options.topics] })
    await this.consumer.run({
      partitionsConsumedConcurrently: this.options.concurrency ?? PARTITIONS,
      eachMessage: async ({ topic, partition, message }) => {
        const value = message.value ?? Buffer.alloc(0)
        let event: AnyEnvelope
        try {
          event = parseEvent(value)
        } catch (error) {
          await this.deadLetter(topic, partition, message.offset, value, message.key, error, 1)
          return
        }
        // Only permanent failures count towards maxAttempts, so a long outage does not use them up.
        let failures = 0
        for (let attempt = 1; ; attempt++) {
          try {
            await this.handler(event)
            return
          } catch (error) {
            const transient = !(error instanceof ContractError) && isTransient(error)
            if (!transient) failures++
            if (!transient && (error instanceof ContractError || failures >= this.maxAttempts)) {
              await this.deadLetter(topic, partition, message.offset, value, message.key, error, attempt)
              return
            }
            // Throwing leaves the offset uncommitted, so the next owner of the partition retries.
            if (this.stopping) throw new Stopping(`${event.name} ${event.id} left for the next owner`)
            this.logger.warn(
              `${event.name} ${event.id} failed (attempt ${attempt}${transient ? ', transient' : ''}): ${String(error)}`,
            )
            await sleep(Math.min(this.backoffMs * 2 ** (attempt - 1), MAX_BACKOFF_MS))
          }
        }
      },
    })
  }

  private async deadLetter(
    topic: string,
    partition: number,
    offset: string,
    value: Buffer,
    key: Buffer | null,
    error: unknown,
    attempts: number,
  ): Promise<void> {
    this.logger.error(`dead-lettering ${topic}[${partition}]@${offset} after ${attempts} attempt(s): ${String(error)}`)
    await this.dlq.send({
      topic: dlqTopic(topic),
      messages: [
        {
          key,
          value,
          headers: {
            'dlq-error': String(error instanceof Error ? error.message : error).slice(0, 1000),
            'dlq-attempts': String(attempts),
            'dlq-source': `${topic}/${partition}/${offset}`,
            'dlq-consumer': this.options.groupId,
          },
        },
      ],
    })
  }

  async stop(): Promise<void> {
    this.assigned = false
    this.stopping = true
    await this.consumer.disconnect()
    await this.dlq.disconnect()
  }
}
