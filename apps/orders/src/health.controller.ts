import { Controller, Get, Inject, Optional, ServiceUnavailableException } from '@nestjs/common'
import { DB, type Db } from './db.js'

export const READINESS = Symbol('READINESS')
export interface Readiness {
  readonly ready: boolean
}

@Controller('health')
export class HealthController {
  constructor(
    @Inject(DB) private readonly db: Db,
    @Optional() @Inject(READINESS) private readonly events?: Readiness,
  ) {}

  // Liveness: the process answers. A failing database must not restart every pod.
  @Get('live')
  live(): { status: 'ok' } {
    return { status: 'ok' }
  }

  // Readiness: the database answers and the consumer has joined its group.
  @Get()
  async check(): Promise<{ status: 'ok' }> {
    try {
      await this.db.$queryRaw`SELECT 1`
    } catch {
      throw new ServiceUnavailableException('database unavailable')
    }
    if (this.events && !this.events.ready)
      throw new ServiceUnavailableException('consumer has not joined its group yet')
    return { status: 'ok' }
  }
}
