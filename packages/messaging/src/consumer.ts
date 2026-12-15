import { Logger } from '@nestjs/common'
import { type AnyEnvelope, ContractError, dlqTopic, PARTITIONS, parseEvent } from '@eop/contracts'
import kafkaClient from '@confluentinc/kafka-javascript'
import { contextOf, inSpan, metrics, secondsSince, SpanKind } from '@eop/telemetry'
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

const MAX_BACKOFF_MS = 5_000

class RetryLater extends Error {}

interface Failing {
  offset: string
  attempts: number
  failures: number
}

// Partitions are handled in parallel, messages within one partition one after another. A failed
// message is not retried inside the handler: the consumer pauses its partition, throws, and the
// client seeks back to it, so the message comes again after the backoff. Nothing behind it on the
// same partition is handled first, which keeps the per-order event order. Retrying in place would
// be simpler but stalls more than the one partition: this client fetches new messages only while
// no worker holds a partition, and it runs rebalance callbacks only while fetching, so a handler
// that loops on its retries holds up the other partitions of this member and, under the eager
// assignor, every rebalance of the group.
// A message that fails maxAttempts times goes to the dead-letter topic, except when the error is
// transient (database or network away): that one is retried until it passes, also by the next
// owner of the partition after a rebalance or a shutdown.
export class EventConsumer {
  private readonly logger: Logger
  private readonly consumer: ReturnType<Kafka['consumer']>
  private readonly dlq: ReturnType<Kafka['producer']>
  private readonly maxAttempts: number
  private readonly backoffMs: number
  private assigned = false
  private stopping = false
  // Per partition, the message that is waiting for its next attempt.
  private readonly failing = new Map<string, Failing>()
  private readonly resumeTimers = new Set<NodeJS.Timeout>()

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
      eachMessage: async ({ topic, partition, message, pause }) => {
        const value = message.value ?? Buffer.alloc(0)
        let event: AnyEnvelope
        try {
          event = parseEvent(value)
        } catch (error) {
          await this.deadLetterOrWait(pause, topic, partition, message.offset, value, message.key, error, 1)
          metrics.messages.inc({ topic, event: 'unknown', outcome: 'dead_letter' })
          return
        }
        const key = `${topic}/${partition}`
        const previous = this.failing.get(key)
        const state =
          previous?.offset === message.offset ? previous : { offset: message.offset, attempts: 0, failures: 0 }
        state.attempts++
        const labels = { topic, event: event.name }
        const started = performance.now()
        try {
          await inSpan(
            `process ${topic}`,
            {
              kind: SpanKind.CONSUMER,
              parent: contextOf(headerText(message.headers?.traceparent) ?? event.traceparent),
              attributes: {
                'messaging.system': 'kafka',
                'messaging.operation.type': 'process',
                'messaging.destination.name': topic,
                'messaging.destination.partition.id': String(partition),
                'messaging.kafka.offset': Number(message.offset),
                'messaging.message.id': event.id,
                'messaging.consumer.group.name': this.options.groupId,
                'eop.event': event.name,
                'eop.attempt': state.attempts,
              },
            },
            () => this.handler(event),
          )
          metrics.messageDuration.observe(labels, secondsSince(started))
          metrics.messages.inc({ ...labels, outcome: 'ok' })
          this.failing.delete(key)
          return
        } catch (error) {
          metrics.messageDuration.observe(labels, secondsSince(started))
          // Only permanent failures count towards maxAttempts, so a long outage does not use them up.
          const transient = !(error instanceof ContractError) && isTransient(error)
          if (!transient) state.failures++
          if (!transient && (error instanceof ContractError || state.failures >= this.maxAttempts)) {
            await this.deadLetterOrWait(
              pause,
              topic,
              partition,
              message.offset,
              value,
              message.key,
              error,
              state.attempts,
            )
            metrics.messages.inc({ ...labels, outcome: 'dead_letter' })
            this.failing.delete(key)
            return
          }
          metrics.messages.inc({ ...labels, outcome: 'retry' })
          this.failing.set(key, state)
          const delay = Math.min(this.backoffMs * 2 ** (state.attempts - 1), MAX_BACKOFF_MS)
          // While stopping, the offset simply stays uncommitted and the next owner retries.
          if (!this.stopping) this.resumeAfter(pause(), delay)
          throw new RetryLater(
            `${event.name} ${event.id} failed (attempt ${state.attempts}${transient ? ', transient' : ''}), ` +
              `next attempt in ${delay} ms: ${String(error)}`,
          )
        }
      },
    })
  }

  private resumeAfter(resume: () => void, delay: number): void {
    const timer = setTimeout(() => {
      this.resumeTimers.delete(timer)
      try {
        resume()
      } catch (error) {
        // Throws only when the consumer has disconnected meanwhile.
        this.logger.warn(`could not resume a paused partition: ${String(error)}`)
      }
    }, delay)
    this.resumeTimers.add(timer)
  }

  // A dead-letter topic that cannot be written (a missing ACL, the broker away) must not turn into
  // a loop at full speed on the same message: it waits like a failed attempt and comes again.
  private async deadLetterOrWait(
    pause: () => () => void,
    ...args: Parameters<EventConsumer['deadLetter']>
  ): Promise<void> {
    try {
      await this.deadLetter(...args)
    } catch (error) {
      if (!this.stopping) this.resumeAfter(pause(), MAX_BACKOFF_MS)
      const [topic, partition, offset] = args
      throw new RetryLater(
        `could not dead-letter ${topic}[${partition}]@${offset}, next attempt in ${MAX_BACKOFF_MS} ms: ${String(error)}`,
      )
    }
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
    for (const timer of this.resumeTimers) clearTimeout(timer)
    this.resumeTimers.clear()
    await this.consumer.disconnect()
    await this.dlq.disconnect()
  }
}

function headerText(value: Buffer | string | (Buffer | string)[] | undefined): string | undefined {
  const first = Array.isArray(value) ? value[0] : value
  return first === undefined ? undefined : first.toString()
}
