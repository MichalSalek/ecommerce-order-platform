-- The provider is called by a worker instead of the event handler, so the row carries what the
-- worker needs: the customer to charge, a lease that lets several pods share the rows and that
-- also schedules the next attempt, and the number of attempts so far. Rows left in CHARGING by an
-- older version have no customer yet; the redelivered reservation event fills it in.
ALTER TABLE "payment" ADD COLUMN "customer_id" TEXT;
ALTER TABLE "payment" ADD COLUMN "attempts" INTEGER NOT NULL DEFAULT 0;
ALTER TABLE "payment" ADD COLUMN "lease_until" TIMESTAMPTZ(3);
CREATE INDEX "payment_unsettled_idx" ON "payment" ("lease_until") WHERE "status" IN ('CHARGING', 'REFUNDING');

-- The fake provider's own records: the idempotency store a real card processor keeps on its side.
-- It lives in this database only because the provider is simulated.
CREATE TABLE "fake_provider_charge" (
    "idempotency_key" TEXT NOT NULL,
    "payment_id" UUID NOT NULL,
    "status" TEXT NOT NULL,
    "amount_cents" INTEGER NOT NULL,
    "refunded_at" TIMESTAMPTZ(3),
    "created_at" TIMESTAMPTZ(3) NOT NULL DEFAULT CURRENT_TIMESTAMP,

    CONSTRAINT "fake_provider_charge_pkey" PRIMARY KEY ("idempotency_key")
);
CREATE UNIQUE INDEX "fake_provider_charge_payment_id_key" ON "fake_provider_charge"("payment_id");
