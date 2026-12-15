-- Pruning deletes inbox rows by age (packages/outbox/src/prune.ts).
CREATE INDEX "inbox_message_processed_at_idx" ON "inbox_message" ("processed_at");
