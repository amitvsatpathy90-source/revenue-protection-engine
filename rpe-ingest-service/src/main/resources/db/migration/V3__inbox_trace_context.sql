-- W3C trace context of the webhook request, carried across the inbox so the poller can continue the trace (ADR-25).
-- Additive and nullable: legacy rows and untraced requests leave both NULL and the poller starts a fresh trace.
ALTER TABLE ingest.inbox
    ADD COLUMN traceparent TEXT,
    ADD COLUMN tracestate  TEXT;
