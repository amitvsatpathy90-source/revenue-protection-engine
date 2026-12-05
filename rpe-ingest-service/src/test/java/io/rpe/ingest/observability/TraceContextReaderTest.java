package io.rpe.ingest.observability;

import io.micrometer.tracing.Span;
import io.micrometer.tracing.Tracer;
import io.micrometer.tracing.propagation.Propagator;
import org.junit.jupiter.api.Test;
import org.mockito.ArgumentCaptor;
import org.mockito.InOrder;

import java.util.Map;

import static org.junit.jupiter.api.Assertions.assertDoesNotThrow;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.Mockito.inOrder;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.verifyNoInteractions;
import static org.mockito.Mockito.when;

class TraceContextReaderTest {

    private static final String TRACEPARENT = "00-0af7651916cd43dd8448eb211c80319c-b7ad6b7169203331-01";

    private final Tracer tracer = mock(Tracer.class);
    private final Propagator propagator = mock(Propagator.class);
    private final TraceContextReader reader = new TraceContextReader(tracer, propagator);

    @Test
    void missingOrBlankContextIsANoOp() {
        assertDoesNotThrow(() -> reader.restore(null, null, "rpe.inbox.publish").close());
        assertDoesNotThrow(() -> reader.restore("  ", "k=v", "rpe.inbox.publish").close());

        verifyNoInteractions(tracer, propagator);
    }

    @Test
    @SuppressWarnings("unchecked")
    void restoresThePersistedContextAsRemoteParentAndEndsTheSpan() {
        Span.Builder builder = mock(Span.Builder.class);
        Span span = mock(Span.class);
        Tracer.SpanInScope inScope = mock(Tracer.SpanInScope.class);
        when(propagator.extract(any(), any())).thenReturn(builder);
        when(builder.name("rpe.inbox.publish")).thenReturn(builder);
        when(builder.start()).thenReturn(span);
        when(tracer.withSpan(span)).thenReturn(inScope);

        reader.restore(TRACEPARENT, "k=v", "rpe.inbox.publish").close();

        ArgumentCaptor<Map<String, String>> carrier = ArgumentCaptor.forClass(Map.class);
        verify(propagator).extract(carrier.capture(), any());
        assertEquals(TRACEPARENT, carrier.getValue().get("traceparent"));
        assertEquals("k=v", carrier.getValue().get("tracestate"));
        InOrder order = inOrder(inScope, span);
        order.verify(inScope).close();     // scope restored first, then the span ends
        order.verify(span).end();
    }

    @Test
    @SuppressWarnings("unchecked")
    void omitsBlankTracestate() {
        Span.Builder builder = mock(Span.Builder.class);
        when(propagator.extract(any(), any())).thenReturn(builder);
        when(builder.name(any())).thenReturn(builder);
        when(builder.start()).thenReturn(mock(Span.class));
        when(tracer.withSpan(any())).thenReturn(mock(Tracer.SpanInScope.class));

        reader.restore(TRACEPARENT, " ", "rpe.inbox.publish").close();

        ArgumentCaptor<Map<String, String>> carrier = ArgumentCaptor.forClass(Map.class);
        verify(propagator).extract(carrier.capture(), any());
        assertFalse(carrier.getValue().containsKey("tracestate"));
    }

    @Test
    void malformedContextFailsOpen() {
        when(propagator.extract(any(), any())).thenThrow(new IllegalArgumentException("bad traceparent"));

        assertDoesNotThrow(() -> reader.restore("garbage", null, "rpe.inbox.publish").close());

        verify(tracer, never()).withSpan(any());
    }
}
