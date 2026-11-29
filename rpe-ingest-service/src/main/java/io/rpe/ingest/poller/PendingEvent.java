package io.rpe.ingest.poller;

import java.time.Instant;

/**
 * An inbox row waiting to be published.
 *
 * @param id          inbox row id
 * @param accountId   Kafka record key (keeps one account on one partition)
 * @param payloadJson stored outbound event, published as-is
 * @param receivedAt  server-side receive time; published as the Kafka record timestamp (ADR-33 item 8)
 */
public record PendingEvent(long id, String accountId, String payloadJson, Instant receivedAt) {
}
