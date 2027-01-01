package io.rpe.ingest.observability;

/**
 * W3C trace context captured from the webhook request (ADR-25): {@code traceparent} and {@code tracestate}.
 * Both are nullable; {@link #EMPTY} is stored as NULL columns and the poller then starts a fresh trace.
 */
public record TraceCarrier(String traceparent, String tracestate) {

    public static final TraceCarrier EMPTY = new TraceCarrier(null, null);
}
