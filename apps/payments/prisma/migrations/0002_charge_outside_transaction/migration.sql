-- The provider is no longer called inside a transaction: a charge or refund in flight is recorded
-- first (CHARGING, REFUNDING), and a cancellation that arrives during a charge is remembered.
-- Additive, but pods of v0.2.0 do not know the new states: a v0.2.0 pod that gets a cancellation
-- for a CHARGING row drops it. Upgrading a live v0.2.0 release therefore needs payments stopped
-- first (scale to 0, upgrade, let the new pods drain the topics); fresh installs are unaffected.
ALTER TYPE "PaymentStatus" ADD VALUE IF NOT EXISTS 'CHARGING';
ALTER TYPE "PaymentStatus" ADD VALUE IF NOT EXISTS 'REFUNDING';
ALTER TABLE "payment" ADD COLUMN "cancel_requested" BOOLEAN NOT NULL DEFAULT false;
