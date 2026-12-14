// Every event is keyed by orderId, so all events of one order land on one partition per topic and
// keep their order there. Events of one order on different topics have no relative order; the
// consumers handle that through state, not through arrival order.
export const TOPICS = {
  orders: 'orders.events.v1',
  inventory: 'inventory.events.v1',
  payments: 'payments.events.v1',
} as const

export type Topic = (typeof TOPICS)[keyof typeof TOPICS]

export const ALL_TOPICS: readonly Topic[] = Object.values(TOPICS)

export const dlqTopic = (topic: string): string => `${topic}.dlq`

export const PARTITIONS = 6
