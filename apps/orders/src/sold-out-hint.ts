import { Redis } from 'ioredis'
import { metrics } from '@eop/telemetry'

export const SOLD_OUT_HINT = Symbol('SOLD_OUT_HINT')

// A short-lived note in Redis that a sale has no units left, so a crowd of late buyers gets its
// answer without a transaction each. It is only a hint: the quota row in PostgreSQL decides, a
// missing or stale hint costs one transaction, and with Redis down every order goes to the
// database. It must stay short, because returned units make a sale available again.
export interface SoldOutHint {
  anySoldOut(skus: string[]): Promise<boolean>
  mark(sku: string): Promise<void>
  clear(skus: string[]): Promise<void>
  close(): Promise<void>
}

const TTL_MS = 1000
const key = (sku: string) => `sold-out:${sku}`

export const noHint: SoldOutHint = {
  anySoldOut: async () => false,
  mark: async () => {},
  clear: async () => {},
  close: async () => {},
}

export function redisHint(url: string, password?: string): SoldOutHint {
  // Fail fast instead of queueing commands while Redis is away: a hint that arrives late is useless.
  const redis = new Redis(url, {
    password,
    enableOfflineQueue: false,
    maxRetriesPerRequest: 0,
    commandTimeout: 200,
    lazyConnect: false,
  })
  redis.on('error', () => {})
  const guarded = async <T>(fallback: T, call: () => Promise<T>): Promise<T> => {
    try {
      return await call()
    } catch {
      metrics.soldOutHintErrors.inc()
      return fallback
    }
  }
  return {
    anySoldOut: (skus) =>
      skus.length === 0
        ? Promise.resolve(false)
        : guarded(false, async () => (await redis.exists(...skus.map(key))) > 0),
    mark: (sku) => guarded(undefined, async () => void (await redis.set(key(sku), '1', 'PX', TTL_MS))),
    clear: (skus) =>
      skus.length === 0 ? Promise.resolve() : guarded(undefined, async () => void (await redis.del(...skus.map(key)))),
    close: async () => void redis.disconnect(),
  }
}
