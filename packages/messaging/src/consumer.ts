import { Logger } from '@nestjs/common'
import { type AnyEnvelope, ContractError, dlqTopic, parseEvent } from '@eop/contracts'
import kafkaClient from '@confluentinc/kafka-javascript'
import type { Kafka } from './kafka.js'

export type EventHandler = (event: AnyEnvelope) => Promise<void>

export interface ConsumerOptions {
  groupId: string
  topics: readonly string[]
  maxAttempts?: number
  backoffMs?: number
}

const sleep = (ms: number) => new Promise((resolve) => setTimeout(resolve, ms))

// Retries happen in place, so a failing message holds back the rest of its partition until it
// succeeds or goes to the dead-letter topic. That keeps the per-order event order intact, at the
// cost of head-of-line blocking; work that may be slow for long (sending e-mail) belongs on a
// work queue instead.
export class EventConsumer {
  private readonly logger: Logger
  private readonly consumer: ReturnType<Kafka['consumer']>
  private readonly dlq: ReturnType<Kafka['producer']>
  private readonly maxAttempts: number
  private readonly backoffMs: number
  private assigned = false

  constructor(
    kafka: Kafka,
    private readonly options: ConsumerOptions,
    private readonly handler: EventHandler,
  ) {
    this.logger = new Logger(`EventConsumer:${options.groupId}`)
    this.consumer = kafka.consumer({
      kafkaJS: { groupId: options.groupId, fromBeginning: true, autoCommit: true },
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

  // True once this member has joined its group, even when it got no partitions (more instances
  // than partitions), so a spare instance still counts as ready.
  get ready(): boolean {
    return this.assigned
  }

  async start(): Promise<void> {
    await this.dlq.connect()
    await this.consumer.connect()
    await this.consumer.subscribe({ topics: [...this.options.topics] })
    await this.consumer.run({
      eachMessage: async ({ topic, partition, message }) => {
        const value = message.value ?? Buffer.alloc(0)
        let event: AnyEnvelope
        try {
          event = parseEvent(value)
        } catch (error) {
          await this.deadLetter(topic, partition, message.offset, value, message.key, error, 1)
          return
        }
        for (let attempt = 1; ; attempt++) {
          try {
            await this.handler(event)
            return
          } catch (error) {
            if (error instanceof ContractError || attempt >= this.maxAttempts) {
              await this.deadLetter(topic, partition, message.offset, value, message.key, error, attempt)
              return
            }
            this.logger.warn(`${event.name} ${event.id} failed (attempt ${attempt}): ${String(error)}`)
            await sleep(this.backoffMs * 2 ** (attempt - 1))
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
    await this.consumer.disconnect()
    await this.dlq.disconnect()
  }
}
