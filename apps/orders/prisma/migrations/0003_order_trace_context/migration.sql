-- The trace context of the request that placed the order, so a cancellation by the timeout job,
-- which runs on its own, joins the trace of that order.
ALTER TABLE "orders" ADD COLUMN "trace_parent" TEXT;
