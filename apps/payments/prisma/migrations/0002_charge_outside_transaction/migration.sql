-- The provider is no longer called inside a transaction: a charge or refund in flight is recorded
-- first (CHARGING, REFUNDING), and a cancellation that arrives during a charge is remembered.
-- Additive only, so pods of the previous version keep working during a rolling update.
ALTER TYPE "PaymentStatus" ADD VALUE IF NOT EXISTS 'CHARGING';
ALTER TYPE "PaymentStatus" ADD VALUE IF NOT EXISTS 'REFUNDING';
ALTER TABLE "payment" ADD COLUMN "cancel_requested" BOOLEAN NOT NULL DEFAULT false;
