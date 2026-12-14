import { ServiceUnavailableException } from '@nestjs/common'
import { describe, expect, it } from 'vitest'
import type { Db } from './db.js'
import { HealthController } from './health.controller.js'

const db = (up: boolean) =>
  ({ $queryRaw: async () => (up ? [{ '?column?': 1 }] : Promise.reject(new Error('down'))) }) as unknown as Db

describe('HealthController', () => {
  it('is not ready until the consumer has joined its group', async () => {
    const events = { ready: false }
    const health = new HealthController(db(true), events)
    await expect(health.check()).rejects.toBeInstanceOf(ServiceUnavailableException)
    events.ready = true
    await expect(health.check()).resolves.toEqual({ status: 'ok' })
  })

  it('is not ready without the database, but stays alive', async () => {
    const health = new HealthController(db(false), { ready: true })
    await expect(health.check()).rejects.toBeInstanceOf(ServiceUnavailableException)
    expect(health.live()).toEqual({ status: 'ok' })
  })

  it('needs only the database when the service runs without events', async () => {
    await expect(new HealthController(db(true)).check()).resolves.toEqual({ status: 'ok' })
  })
})
