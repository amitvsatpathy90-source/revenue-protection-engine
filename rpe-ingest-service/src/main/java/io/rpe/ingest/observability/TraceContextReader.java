package io.rpe.ingest.observability;

import io.micrometer.tracing.Span;
import io.micrometer.tracing.Tracer;
import io.micrometer.tracing.propagation.Propagator;
import org.springframework.stereotype.Component;

import java.util.HashMap;
import java.util.Map;

/**
 * Restores the W3C trace context persisted on an inbox row (ADR-25) so the poller's publish continues the
 * webhook's trace across the durable-queue gap. Per-service copy of relay's reader (no shared jar).
 *
 * <p>Fail-open: a missing or malformed context returns a no-op scope, so the send runs under no restored
 * parent and the Kafka template starts a fresh trace. Never throws into the publish path.
 */
@Component
public class TraceContextReader {

    /**
     * A restored span; {@link #close()} ends it and restores the previous context. Unlike
     * {@link AutoCloseable#close()} it declares no checked exception.
     */
    public interface Scope extends AutoCloseable {
        @Override
        void close();
    }

    private static final Scope NO_OP = () -> {
    };

    private final Tracer tracer;
    private final Propagator propagator;

    public TraceContextReader(Tracer tracer, Propagator propagator) {
        this.tracer = tracer;
        this.propagator = propagator;
    }

    /**
     * Starts a span whose remote parent is the persisted context and makes it current. With it current, the
     * observation-enabled {@code KafkaTemplate} emits the produce span as its child and injects the header.
     *
     * @param spanName operation name only; no account id or payload (ADR-25 R4)
     */
    public Scope restore(String traceparent, String tracestate, String spanName) {
        if (traceparent == null || traceparent.isBlank()) {
            return NO_OP;
        }
        try {
            Map<String, String> carrier = new HashMap<>();
            carrier.put("traceparent", traceparent);
            if (tracestate != null && !tracestate.isBlank()) {
                carrier.put("tracestate", tracestate);
            }
            Span span = propagator.extract(carrier, Map::get).name(spanName).start();
            Tracer.SpanInScope inScope = tracer.withSpan(span);
            return () -> {
                inScope.close();
                span.end();
            };
        } catch (RuntimeException e) {
            return NO_OP;   // malformed stored context must not block publishing
        }
    }
}
