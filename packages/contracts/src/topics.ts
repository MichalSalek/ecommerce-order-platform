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

// DECISION: retention is set on every topic, and so is the segment size: Kafka deletes only closed
// segments, so a message stays readable for up to retention + segment. The inboxes keep their
// rows longer than that (packages/outbox/src/prune.ts), so a copy delivered again, even to a group
// that lost its offsets and reads from the beginning, still finds its row. The KafkaTopic resources
// in deploy/helm/data use the same values.
export const TOPIC_RETENTION_MS = 7 * 24 * 60 * 60 * 1000
export const TOPIC_SEGMENT_MS = 24 * 60 * 60 * 1000
