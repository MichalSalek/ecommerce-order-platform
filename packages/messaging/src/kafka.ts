import { KafkaJS } from '@confluentinc/kafka-javascript'
import { PARTITIONS, TOPIC_RETENTION_MS, TOPIC_SEGMENT_MS } from '@eop/contracts'

export type Kafka = KafkaJS.Kafka

export interface KafkaLogin {
  username: string
  password: string
}

// Without a login the connection is plain text with no authentication, as in Compose and the tests;
// the kind cluster requires SCRAM-SHA-512.
export function createKafka(clientId: string, brokers: string[], login?: KafkaLogin): Kafka {
  return new KafkaJS.Kafka({
    kafkaJS: {
      clientId,
      brokers,
      logLevel: KafkaJS.logLevel.WARN,
      ...(login && { sasl: { mechanism: 'scram-sha-512', ...login } }),
    },
  })
}

// Reads the login from KAFKA_USERNAME and KAFKA_PASSWORD; both or neither.
export function kafkaLogin(env: { KAFKA_USERNAME?: string; KAFKA_PASSWORD?: string }): KafkaLogin | undefined {
  if (!env.KAFKA_USERNAME && !env.KAFKA_PASSWORD) return undefined
  if (!env.KAFKA_USERNAME || !env.KAFKA_PASSWORD)
    throw new Error('set both KAFKA_USERNAME and KAFKA_PASSWORD, or neither')
  return { username: env.KAFKA_USERNAME, password: env.KAFKA_PASSWORD }
}

// Local runs and tests create their topics here. On Kubernetes the topics are declared as resources
// and this is switched off (KAFKA_CREATE_TOPICS=false), so the cluster owns partitions and retention.
export async function ensureTopics(kafka: Kafka, topics: readonly string[], partitions = PARTITIONS): Promise<void> {
  const admin = kafka.admin()
  await admin.connect()
  try {
    const existing = new Set(await admin.listTopics())
    const missing = topics.filter((t) => !existing.has(t))
    if (missing.length > 0) {
      await admin.createTopics({
        topics: missing.map((topic) => ({
          topic,
          numPartitions: partitions,
          configEntries: [
            { name: 'retention.ms', value: String(TOPIC_RETENTION_MS) },
            { name: 'segment.ms', value: String(TOPIC_SEGMENT_MS) },
          ],
        })),
      })
    }
  } finally {
    await admin.disconnect()
  }
}
