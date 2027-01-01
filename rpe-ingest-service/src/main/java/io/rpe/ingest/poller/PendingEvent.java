package io.rpe.ingest.poller;

import java.time.Instant;

/**
 * An inbox row waiting to be published.
 *
 * @param id          inbox row id
 * @param accountId   Kafka record key (keeps one account on one partition)
 * @param payloadJson stored outbound event, published as-is
 * @param receivedAt  server-side receive time; published as the Kafka record timestamp (ADR-33 item 8)
 * @param traceparent W3C trace context of the webhook request, or null (ADR-25)
 * @param tracestate  W3C tracestate, or null
 */
public record PendingEvent(long id, String accountId, String payloadJson, Instant receivedAt,
                           String traceparent, String tracestate) {

    /**
     * Row without a stored trace context (legacy rows).
     */
    public PendingEvent(long id, String accountId, String payloadJson, Instant receivedAt) {
        this(id, accountId, payloadJson, receivedAt, null, null);
    }
}
