package io.rpe.ingest.web;

import io.rpe.ingest.config.IngestProperties;
import io.rpe.ingest.service.IngestResult;
import io.rpe.ingest.service.WebhookIngestService;
import org.junit.jupiter.api.Test;
import org.springframework.http.ResponseEntity;
import org.springframework.mock.web.MockHttpServletRequest;
import org.springframework.util.unit.DataSize;

import java.io.IOException;
import java.time.Instant;
import java.util.Arrays;

import static org.junit.jupiter.api.Assertions.assertThrowsExactly;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.mockito.AdditionalMatchers.aryEq;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyString;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

/**
 * Unit tests for the webhook controller's body bound and status mapping; no web context is started.
 */
class WebhookControllerTest {

    private static final int MAX = 16;

    private final WebhookIngestService service = mock(WebhookIngestService.class);
    private final WebhookController controller = new WebhookController(service, properties(DataSize.ofBytes(MAX)));

    private static IngestProperties properties(DataSize maxBody) {
        return new IngestProperties(null, null, null, maxBody, null, null);
    }

    private static MockHttpServletRequest request(byte[] body) {
        MockHttpServletRequest request = new MockHttpServletRequest("POST", "/webhooks/razorpay");
        request.setContent(body);
        return request;
    }

    /**
     * Request whose length is unknown up front, as with a chunked body.
     */
    private static MockHttpServletRequest chunked(byte[] body) {
        MockHttpServletRequest request = new MockHttpServletRequest("POST", "/webhooks/razorpay") {
            @Override
            public long getContentLengthLong() {
                return -1;
            }
        };
        request.setContent(body);
        return request;
    }

    @Test
    void declaredOversizeIsRefusedWithoutCallingTheService() throws IOException {
        ResponseEntity<Void> response = controller.receive(request(new byte[MAX + 1]), "sig", "evt");

        assertEquals(413, response.getStatusCode().value());
        verify(service, never()).ingest(any(), any(), any(), any());
    }

    @Test
    void chunkedOversizeIsRefusedAfterABoundedRead() throws IOException {
        ResponseEntity<Void> response = controller.receive(chunked(new byte[MAX + 1]), "sig", "evt");

        assertEquals(413, response.getStatusCode().value());
        verify(service, never()).ingest(any(), any(), any(), any());
    }

    @Test
    void bodyAtTheLimitIsAcceptedAndPassedThroughUnchanged() throws IOException {
        byte[] body = new byte[MAX];
        Arrays.fill(body, (byte) 'a');
        when(service.ingest(any(), anyString(), anyString(), any(Instant.class))).thenReturn(IngestResult.ACCEPTED);

        ResponseEntity<Void> response = controller.receive(chunked(body), "sig", "evt");

        assertEquals(200, response.getStatusCode().value());
        verify(service).ingest(aryEq(body), eq("sig"), eq("evt"), any(Instant.class));
    }

    @Test
    void emptyBodyIsABadRequest() throws IOException {
        ResponseEntity<Void> response = controller.receive(request(new byte[0]), "sig", "evt");

        assertEquals(400, response.getStatusCode().value());
        verify(service, never()).ingest(any(), any(), any(), any());
    }

    @Test
    void serviceOutcomesMapToStatusCodes() throws IOException {
        byte[] body = {'{', '}'};
        when(service.ingest(any(), any(), any(), any(Instant.class)))
                .thenReturn(IngestResult.DUPLICATE, IngestResult.UNAUTHORIZED, IngestResult.BAD_REQUEST);

        assertEquals(200, controller.receive(request(body), "s", "e").getStatusCode().value());
        assertEquals(401, controller.receive(request(body), "s", "e").getStatusCode().value());
        assertEquals(400, controller.receive(request(body), "s", "e").getStatusCode().value());
    }

    @Test
    void nonPositiveLimitFailsFast() {
        // Exact type: subclasses must not satisfy this contract
        assertThrowsExactly(IllegalArgumentException.class,
                () -> new WebhookController(service, properties(DataSize.ofBytes(0))));
    }
}

