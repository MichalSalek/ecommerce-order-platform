import { type KafkaLogin, kafkaLogin } from '@eop/messaging'
import { z } from 'zod'

const schema = z.object({
  PORT: z.coerce.number().int().default(3002),
  DATABASE_URL: z.string().min(1),
  KAFKA_BROKERS: z.string().min(1).default('localhost:9094'),
  KAFKA_CREATE_TOPICS: z.stringbool().default(true),
  KAFKA_USERNAME: z.string().min(1).optional(),
  KAFKA_PASSWORD: z.string().min(1).optional(),
})

export type InventoryConfig = z.infer<typeof schema> & { brokers: string[]; kafkaLogin?: KafkaLogin }
export const CONFIG = Symbol('CONFIG')

export function loadConfig(env: NodeJS.ProcessEnv = process.env): InventoryConfig {
  const parsed = schema.parse(env)
  return { ...parsed, brokers: parsed.KAFKA_BROKERS.split(','), kafkaLogin: kafkaLogin(parsed) }
}
