import { type KafkaLogin, kafkaLogin } from '@eop/messaging'
import { z } from 'zod'

const schema = z.object({
  PORT: z.coerce.number().int().default(3003),
  DATABASE_URL: z.string().min(1),
  KAFKA_BROKERS: z.string().min(1).default('localhost:9094'),
  KAFKA_CREATE_TOPICS: z.stringbool().default(true),
  KAFKA_USERNAME: z.string().min(1).optional(),
  KAFKA_PASSWORD: z.string().min(1).optional(),
  // Simulated provider round trip. Raising it above ORDER_TIMEOUT_MS reproduces late payments.
  PAYMENT_LATENCY_MS: z.coerce.number().int().min(0).default(50),
  // Round trip for customers whose id starts with "slow": reproduces a payment that outlives the
  // order's timeout.
  PAYMENT_SLOW_MS: z.coerce.number().int().min(0).default(10_000),
  // The worker that calls the provider: how often it looks for payments to settle, and how many
  // calls it makes at once.
  PAYMENT_POLL_MS: z.coerce.number().int().min(10).default(100),
  PAYMENT_CONCURRENCY: z.coerce.number().int().min(1).default(16),
})

export type PaymentsConfig = z.infer<typeof schema> & { brokers: string[]; kafkaLogin?: KafkaLogin }
export const CONFIG = Symbol('CONFIG')

export function loadConfig(env: NodeJS.ProcessEnv = process.env): PaymentsConfig {
  const parsed = schema.parse(env)
  return { ...parsed, brokers: parsed.KAFKA_BROKERS.split(','), kafkaLogin: kafkaLogin(parsed) }
}
