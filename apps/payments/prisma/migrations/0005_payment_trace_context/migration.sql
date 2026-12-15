-- The trace context of the event that asked for the charge or the refund, so the worker's
-- provider call, which runs later and on its own, joins the trace of that order.
ALTER TABLE "payment" ADD COLUMN "trace_parent" TEXT;
