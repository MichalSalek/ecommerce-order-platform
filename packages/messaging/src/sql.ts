// The subset of a Prisma client (or of its transaction client) that the shared SQL needs. Each
// service has its own generated client, so the packages depend on this shape, not on a client.
export interface SqlClient {
  $executeRaw(query: TemplateStringsArray, ...values: unknown[]): PromiseLike<number>
  $queryRaw<T = unknown>(query: TemplateStringsArray, ...values: unknown[]): PromiseLike<T>
}
