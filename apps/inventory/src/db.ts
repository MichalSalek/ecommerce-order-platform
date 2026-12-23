import { PrismaPg } from '@prisma/adapter-pg'
import { type RunInTransaction, wakingRelays } from '@eop/outbox'
import { PrismaClient } from './generated/prisma/client.js'

export const DB = Symbol('DB')
export type Db = PrismaClient

export function createDb(url: string): Db {
  return new PrismaClient({ adapter: new PrismaPg({ connectionString: url }) })
}

// Short transactions only; the generous limits cover a burst of contended rows in a flash sale.
export const inTransaction = (db: Db): RunInTransaction =>
  wakingRelays((fn) => db.$transaction((tx) => fn(tx), { maxWait: 10_000, timeout: 15_000 }))
