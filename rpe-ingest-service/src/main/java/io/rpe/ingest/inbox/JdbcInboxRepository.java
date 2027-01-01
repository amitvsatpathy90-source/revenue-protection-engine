package io.rpe.ingest.inbox;

import io.rpe.ingest.observability.TraceCarrier;
import io.rpe.ingest.observability.TraceContextWriter;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.stereotype.Repository;

import java.sql.Timestamp;

/**
 * PostgreSQL inbox. One statement does both dedup checks: {@code ON CONFLICT DO NOTHING} (no target) covers the
 * unique event id and the partial unique payment index, so a redelivery and a second event for an already
 * forwarded payment both return "not inserted". The webhook's trace context is stored with the row (ADR-25).
 */
@Repository
public class JdbcInboxRepository implements InboxRepository {

    private static final String INSERT = """
            INSERT INTO ingest.inbox
                (event_id, event_type, payment_id, account_id, status, reason, payload, received_at,
                 traceparent, tracestate)
            VALUES (?, ?, ?, ?, ?, ?, ?::jsonb, ?, ?, ?)
            ON CONFLICT DO NOTHING
            """;

    private final JdbcTemplate jdbc;
    private final TraceContextWriter traceWriter;

    public JdbcInboxRepository(JdbcTemplate jdbc, TraceContextWriter traceWriter) {
        this.jdbc = jdbc;
        this.traceWriter = traceWriter;
    }

    @Override
    public boolean insert(InboxRecord r) {
        TraceCarrier trace = traceWriter.capture();   // request thread: the webhook span is the active context
        int rows = jdbc.update(INSERT,
                r.eventId(), r.eventType(), r.paymentId(), r.accountId(),
                r.status().name(), r.reason(), r.payloadJson(), Timestamp.from(r.receivedAt()),
                trace.traceparent(), trace.tracestate());
        return rows == 1;
    }
}
