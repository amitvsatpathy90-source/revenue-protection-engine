package io.rpe.ingest.observability;

import io.micrometer.tracing.CurrentTraceContext;
import io.micrometer.tracing.TraceContext;
import io.micrometer.tracing.Tracer;
import io.micrometer.tracing.propagation.Propagator;
import org.junit.jupiter.api.Test;

import java.util.Map;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertSame;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.Mockito.doAnswer;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.when;

class TraceContextWriterTest {

    private final Tracer tracer = mock(Tracer.class);
    private final Propagator propagator = mock(Propagator.class);
    private final CurrentTraceContext current = mock(CurrentTraceContext.class);
    private final TraceContextWriter writer = new TraceContextWriter(tracer, propagator);

    @Test
    void noActiveContextReturnsEmpty() {
        when(tracer.currentTraceContext()).thenReturn(current);
        when(current.context()).thenReturn(null);

        assertSame(TraceCarrier.EMPTY, writer.capture());
    }

    @Test
    @SuppressWarnings("unchecked")
    void capturesTheInjectedTraceparentAndTracestate() {
        TraceContext context = mock(TraceContext.class);
        when(tracer.currentTraceContext()).thenReturn(current);
        when(current.context()).thenReturn(context);
        doAnswer(inv -> {
            Map<String, String> carrier = inv.getArgument(1);
            carrier.put("traceparent", "00-0af7651916cd43dd8448eb211c80319c-b7ad6b7169203331-01");
            carrier.put("tracestate", "k=v");
            return null;
        }).when(propagator).inject(eq(context), any(), any());

        TraceCarrier carrier = writer.capture();

        assertEquals("00-0af7651916cd43dd8448eb211c80319c-b7ad6b7169203331-01", carrier.traceparent());
        assertEquals("k=v", carrier.tracestate());
    }
}
