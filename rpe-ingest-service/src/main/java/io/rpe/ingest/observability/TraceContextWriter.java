package io.rpe.ingest.observability;

import io.micrometer.tracing.TraceContext;
import io.micrometer.tracing.Tracer;
import io.micrometer.tracing.propagation.Propagator;
import org.springframework.stereotype.Component;

import java.util.HashMap;
import java.util.Map;

/**
 * Captures the active trace context as a W3C {@link TraceCarrier} (ADR-25).
 *
 * <p>Called on the request thread while the webhook's server span is the active context, immediately before
 * the inbox insert, so the persisted context is the originating request. Per-service copy of detection's
 * writer (no shared jar). Fail-open: no active span returns {@link TraceCarrier#EMPTY}.
 */
@Component
public class TraceContextWriter {

    private final Tracer tracer;
    private final Propagator propagator;

    public TraceContextWriter(Tracer tracer, Propagator propagator) {
        this.tracer = tracer;
        this.propagator = propagator;
    }

    /**
     * @return snapshot of the active trace context, or {@link TraceCarrier#EMPTY} if none
     */
    public TraceCarrier capture() {
        TraceContext context = tracer.currentTraceContext().context();
        if (context == null) {
            return TraceCarrier.EMPTY;
        }
        Map<String, String> carrier = new HashMap<>();
        propagator.inject(context, carrier, (c, key, value) -> c.put(key, value));
        return new TraceCarrier(carrier.get("traceparent"), carrier.get("tracestate"));
    }
}
