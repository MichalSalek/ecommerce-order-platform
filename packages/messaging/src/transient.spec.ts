import { describe, expect, it } from 'vitest'
import { isTransient } from './transient.js'

describe('isTransient', () => {
  it('recognises an unreachable database as reported by Prisma with the pg adapter', () => {
    // Shapes taken from a real call against a closed port.
    expect(isTransient({ name: 'PrismaClientKnownRequestError', code: 'P1001' })).toBe(true)
    expect(
      isTransient({
        name: 'PrismaClientKnownRequestError',
        code: 'P2010',
        meta: { driverAdapterError: { name: 'DriverAdapterError', cause: { kind: 'DatabaseNotReachable' } } },
      }),
    ).toBe(true)
  })

  it('recognises a dropped connection, a shutdown and a serialization failure', () => {
    expect(isTransient({ cause: { kind: 'ConnectionClosed' } })).toBe(true)
    expect(isTransient({ cause: { kind: 'postgres', code: '57P01' } })).toBe(true)
    expect(isTransient({ cause: { originalCode: '40001' } })).toBe(true)
    for (const code of ['53100', '53200', '25006', '28P01', '3D000'])
      expect(isTransient({ cause: { kind: 'postgres', code } }), code).toBe(true)
    expect(isTransient(Object.assign(new Error('connect'), { code: 'ECONNREFUSED' }))).toBe(true)
    expect(isTransient(new Error('Connection terminated unexpectedly'))).toBe(true)
    expect(isTransient({ cause: new Error('Connection terminated unexpectedly') })).toBe(true)
  })

  it('treats bugs and bad data as permanent', () => {
    expect(isTransient(new Error('event for unknown order'))).toBe(false)
    expect(isTransient({ code: 'P2002' })).toBe(false)
    expect(isTransient({ cause: { kind: 'postgres', code: '23505' } })).toBe(false)
    expect(isTransient(null)).toBe(false)
    expect(isTransient('ECONNREFUSED')).toBe(false)
  })
})
