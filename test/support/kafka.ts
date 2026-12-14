import { randomUUID } from 'node:crypto'
import type { Kafka } from '@eop/messaging'

export interface ReadMessage {
  key: string | null
  value: string
  headers: Record<string, string>
}

// Reads a topic from the beginning with a throwaway consumer group until `count` messages arrived.
export async function readTopic(
  kafka: Kafka,
  topic: string,
  count: number,
  timeoutMs = 30_000,
): Promise<ReadMessage[]> {
  const consumer = kafka.consumer({ kafkaJS: { groupId: `test-reader-${randomUUID()}`, fromBeginning: true } })
  const messages: ReadMessage[] = []
  await consumer.connect()
  await consumer.subscribe({ topics: [topic] })
  const done = new Promise<void>((resolve, reject) => {
    const timer = setTimeout(
      () => reject(new Error(`read ${messages.length}/${count} messages of ${topic}`)),
      timeoutMs,
    )
    void consumer.run({
      eachMessage: async ({ message }) => {
        const headers: Record<string, string> = {}
        for (const [name, value] of Object.entries(message.headers ?? {})) headers[name] = String(value)
        messages.push({ key: message.key?.toString() ?? null, value: message.value?.toString() ?? '', headers })
        if (messages.length >= count) {
          clearTimeout(timer)
          resolve()
        }
      },
    })
  })
  try {
    await done
  } finally {
    await consumer.disconnect()
  }
  return messages
}
