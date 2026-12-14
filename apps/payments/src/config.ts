import { z } from 'zod'

const schema = z.object({
  PORT: z.coerce.number().int().default(3003),
  DATABASE_URL: z.string().min(1),
  KAFKA_BROKERS: z.string().min(1).default('localhost:9094'),
  KAFKA_CREATE_TOPICS: z.stringbool().default(true),
  // Simulated provider round trip. Raising it above ORDER_TIMEOUT_MS reproduces late payments.
  PAYMENT_LATENCY_MS: z.coerce.number().int().min(0).default(50),
  // Round trip for customers whose id starts with "slow": reproduces a payment that outlives the
  // order's timeout.
  PAYMENT_SLOW_MS: z.coerce.number().int().min(0).default(10_000),
})

export type PaymentsConfig = z.infer<typeof schema> & { brokers: string[] }
export const CONFIG = Symbol('CONFIG')

export function loadConfig(env: NodeJS.ProcessEnv = process.env): PaymentsConfig {
  const parsed = schema.parse(env)
  return { ...parsed, brokers: parsed.KAFKA_BROKERS.split(',') }
}
