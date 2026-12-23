// Errors that say "the database or the network is not there right now", as opposed to "this
// message cannot be handled". A transient error is retried until it passes: sending a
// compensation (release stock, refund) to the dead-letter topic because the database restarted
// for ten seconds would leave the saga half undone.

// Prisma: login refused, cannot reach the server, timed out, no such database, access denied, closed
// the connection, pool exhausted, transaction could not start or expired.
const PRISMA_CODES = new Set(['P1000', 'P1001', 'P1002', 'P1003', 'P1008', 'P1010', 'P1017', 'P2024', 'P2028'])
// Driver adapter error kinds that mean the connection, not the query, failed.
const ADAPTER_KINDS = new Set([
  'AuthenticationFailed',
  'DatabaseAccessDenied',
  'DatabaseDoesNotExist',
  'DatabaseNotReachable',
  'ConnectionClosed',
  'SocketTimeout',
  'TooManyConnections',
  'TransactionWriteConflict',
])
// PostgreSQL SQLSTATE: connection exceptions, a login or a database that is not there yet, operator
// intervention (shutdown, crash recovery), no disk, memory or connections left, a read-only server
// after a failover, serialization failure, deadlock.
const SQLSTATE = /^(08...|28...|3D000|53...|57P0[1-3]|25006|40001|40P01)$/
// node-postgres reports a connection the server dropped with a plain Error and no code.
const PG_MESSAGES =
  /^(Connection terminated|Client has encountered a connection error|timeout exceeded when trying to connect)/
const NODE_CODES = new Set([
  'ECONNREFUSED',
  'ECONNRESET',
  'ETIMEDOUT',
  'EPIPE',
  'EHOSTUNREACH',
  'ENOTFOUND',
  'EAI_AGAIN',
])

interface ErrorLike {
  code?: unknown
  kind?: unknown
  originalCode?: unknown
  cause?: unknown
  meta?: { driverAdapterError?: unknown }
}

export function isTransient(error: unknown, depth = 0): boolean {
  if (!error || typeof error !== 'object' || depth > 5) return false
  const e = error as ErrorLike
  if (typeof e.code === 'string' && (PRISMA_CODES.has(e.code) || NODE_CODES.has(e.code) || SQLSTATE.test(e.code)))
    return true
  if (typeof e.kind === 'string' && ADAPTER_KINDS.has(e.kind)) return true
  if (e.kind === 'postgres' && typeof e.code === 'string' && SQLSTATE.test(e.code)) return true
  if (typeof e.originalCode === 'string' && SQLSTATE.test(e.originalCode)) return true
  if (error instanceof Error && e.code === undefined && PG_MESSAGES.test(error.message)) return true
  return isTransient(e.meta?.driverAdapterError, depth + 1) || isTransient(e.cause, depth + 1)
}
