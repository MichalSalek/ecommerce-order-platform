import { spawnSync } from 'node:child_process'
import { createServer } from 'node:net'
import { fileURLToPath } from 'node:url'
import { PostgreSqlContainer, type StartedPostgreSqlContainer } from '@testcontainers/postgresql'
import pg from 'pg'
import { GenericContainer, type StartedTestContainer, Wait } from 'testcontainers'

const ROOT = fileURLToPath(new URL('../..', import.meta.url))
export const SERVICES = ['orders', 'inventory', 'payments'] as const
export type Service = (typeof SERVICES)[number]

export interface TestPostgres {
  container: StartedPostgreSqlContainer
  url(service: Service): string
}

// One PostgreSQL with one database per service, migrated with the same `prisma migrate deploy`
// the services run in production.
export async function startPostgres(): Promise<TestPostgres> {
  const container = await new PostgreSqlContainer('postgres:17.12').start()
  const url = (database: string) =>
    `postgresql://${container.getUsername()}:${container.getPassword()}@${container.getHost()}:${container.getPort()}/${database}`
  const admin = new pg.Client({ connectionString: url(container.getDatabase()) })
  await admin.connect()
  for (const service of SERVICES) await admin.query(`CREATE DATABASE ${service}`)
  await admin.end()
  for (const service of SERVICES) {
    const result = spawnSync(`${ROOT}/node_modules/.bin/prisma`, ['migrate', 'deploy'], {
      cwd: `${ROOT}/apps/${service}`,
      env: { ...process.env, DATABASE_URL: url(service) },
      encoding: 'utf8',
    })
    if (result.status !== 0) throw new Error(`migrating ${service} failed: ${result.stderr || result.stdout}`)
  }
  return { container, url }
}

async function freePort(): Promise<number> {
  return new Promise((resolve, reject) => {
    const server = createServer()
    server.listen(0, () => {
      const address = server.address()
      server.close(() =>
        typeof address === 'object' && address ? resolve(address.port) : reject(new Error('no port')),
      )
    })
  })
}

export interface TestKafka {
  container: StartedTestContainer
  brokers: string[]
}

// Kafka advertises the address clients must use, so the host port is chosen before the start.
export async function startKafka(): Promise<TestKafka> {
  const port = await freePort()
  const container = await new GenericContainer('apache/kafka:4.4.0')
    .withExposedPorts({ container: 9094, host: port })
    .withEnvironment({
      KAFKA_NODE_ID: '1',
      KAFKA_PROCESS_ROLES: 'broker,controller',
      KAFKA_LISTENERS: 'PLAINTEXT://:9092,CONTROLLER://:9093,EXTERNAL://:9094',
      KAFKA_ADVERTISED_LISTENERS: `PLAINTEXT://localhost:9092,EXTERNAL://localhost:${port}`,
      KAFKA_LISTENER_SECURITY_PROTOCOL_MAP: 'CONTROLLER:PLAINTEXT,PLAINTEXT:PLAINTEXT,EXTERNAL:PLAINTEXT',
      KAFKA_CONTROLLER_LISTENER_NAMES: 'CONTROLLER',
      KAFKA_CONTROLLER_QUORUM_VOTERS: '1@localhost:9093',
      KAFKA_INTER_BROKER_LISTENER_NAME: 'PLAINTEXT',
      KAFKA_OFFSETS_TOPIC_REPLICATION_FACTOR: '1',
      KAFKA_TRANSACTION_STATE_LOG_REPLICATION_FACTOR: '1',
      KAFKA_TRANSACTION_STATE_LOG_MIN_ISR: '1',
      KAFKA_GROUP_INITIAL_REBALANCE_DELAY_MS: '0',
      KAFKA_AUTO_CREATE_TOPICS_ENABLE: 'false',
    })
    .withWaitStrategy(Wait.forLogMessage(/Kafka Server started/))
    .start()
  return { container, brokers: [`localhost:${port}`] }
}

export interface TestRedis {
  container: StartedTestContainer
  url: string
  password: string
}

export async function startRedis(): Promise<TestRedis> {
  const password = 'test-password'
  const container = await new GenericContainer('redis:8.8.6-alpine')
    .withExposedPorts(6379)
    .withCommand(['redis-server', '--requirepass', password, '--save', '', '--appendonly', 'no'])
    .withWaitStrategy(Wait.forLogMessage(/Ready to accept connections/))
    .start()
  return { container, url: `redis://${container.getHost()}:${container.getMappedPort(6379)}`, password }
}

export async function eventually<T>(
  probe: () => Promise<T>,
  done: (value: T) => boolean,
  timeoutMs = 30_000,
): Promise<T> {
  const deadline = Date.now() + timeoutMs
  for (;;) {
    const value = await probe()
    if (done(value)) return value
    if (Date.now() > deadline)
      throw new Error(`condition not met in ${timeoutMs} ms, last value: ${JSON.stringify(value)}`)
    await new Promise((resolve) => setTimeout(resolve, 200))
  }
}
