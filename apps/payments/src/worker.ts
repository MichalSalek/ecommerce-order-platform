import { Logger } from '@nestjs/common'
import type { Payments } from './payments.js'

export interface WorkerOptions {
  pollMs: number
  // Provider calls in flight at once in this pod.
  concurrency: number
  // How long a taken row belongs to this worker; it should outlast the slowest provider call, or
  // a second pod repeats the call (harmless, the provider is idempotent, but wasted).
  leaseMs: number
  retryMs?: number
}

// Makes the provider calls for the payments table, apart from the Kafka consumer. Each poll takes
// as many due rows as there are free slots, so a slow call holds one slot and not the others.
export class PaymentWorker {
  private readonly logger = new Logger('PaymentWorker')
  private readonly inFlight = new Set<Promise<void>>()
  private timer: NodeJS.Timeout | undefined
  private polling: Promise<void> | undefined
  private stopped = true

  constructor(
    private readonly payments: Payments,
    private readonly options: WorkerOptions,
  ) {}

  start(): void {
    this.stopped = false
    this.polling = this.poll()
  }

  private async poll(): Promise<void> {
    const free = this.options.concurrency - this.inFlight.size
    if (free > 0) {
      try {
        for (const row of await this.payments.claim(free, this.options.leaseMs)) {
          const call = this.payments
            .settle(row, this.options.retryMs)
            .catch((error: unknown) =>
              this.logger.warn(`${row.status} ${row.order_id} failed (attempt ${row.attempts}): ${String(error)}`),
            )
            .finally(() => this.inFlight.delete(call))
          this.inFlight.add(call)
        }
      } catch (error) {
        this.logger.error(`taking payments to settle failed: ${String(error)}`)
      }
    }
    if (!this.stopped) this.timer = setTimeout(() => (this.polling = this.poll()), this.options.pollMs)
  }

  // Waits for the calls in flight. If the pod is killed first, their rows go to another worker
  // once the lease runs out.
  async stop(): Promise<void> {
    this.stopped = true
    clearTimeout(this.timer)
    await this.polling
    await Promise.all(this.inFlight)
  }
}
