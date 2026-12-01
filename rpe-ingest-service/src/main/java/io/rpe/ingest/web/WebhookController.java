package io.rpe.ingest.web;

import io.rpe.ingest.config.IngestProperties;
import io.rpe.ingest.service.IngestResult;
import io.rpe.ingest.service.WebhookIngestService;
import jakarta.servlet.http.HttpServletRequest;
import org.springframework.http.HttpStatus;
import org.springframework.http.ResponseEntity;
import org.springframework.web.bind.annotation.PostMapping;
import org.springframework.web.bind.annotation.RequestHeader;
import org.springframework.web.bind.annotation.RestController;

import java.io.IOException;
import java.time.Instant;

/**
 * Gateway webhook endpoint. The body is read as raw bytes: the signature covers the exact bytes received, so
 * the payload must not be parsed and re-serialized before verification. The read is bounded by
 * {@code ingest.max-body-size}; larger requests are refused with 413 before any verification work.
 */
@RestController
class WebhookController {

    private static final int PAYLOAD_TOO_LARGE = 413;

    private final WebhookIngestService service;
    private final int maxBodyBytes;

    WebhookController(WebhookIngestService service, IngestProperties properties) {
        this.service = service;
        long max = properties.maxBodySize().toBytes();
        if (max < 1 || max >= Integer.MAX_VALUE) {
            throw new IllegalArgumentException("ingest.max-body-size must be at least 1 byte and below 2 GiB");
        }
        this.maxBodyBytes = (int) max;
    }

    /**
     * Receives one webhook delivery.
     *
     * @param request   the raw request; its stream is read at most {@code maxBodyBytes + 1} bytes
     * @param signature value of {@code X-Razorpay-Signature}, absent when the header is missing
     * @param eventId   value of {@code X-Razorpay-Event-Id}, absent when the header is missing
     * @return 200 when stored or recognised, 400 for an empty body, 401 for a bad signature, 413 when too large
     * @throws IOException if the request stream cannot be read
     */
    @PostMapping("/webhooks/razorpay")
    ResponseEntity<Void> receive(HttpServletRequest request,
                                 @RequestHeader(value = "X-Razorpay-Signature", required = false) String signature,
                                 @RequestHeader(value = "X-Razorpay-Event-Id", required = false) String eventId)
            throws IOException {
        // Declared length first (no read needed), then a bounded read for chunked bodies
        if (request.getContentLengthLong() > maxBodyBytes) {
            return ResponseEntity.status(PAYLOAD_TOO_LARGE).build();
        }
        byte[] body = request.getInputStream().readNBytes(maxBodyBytes + 1);
        if (body.length > maxBodyBytes) {
            return ResponseEntity.status(PAYLOAD_TOO_LARGE).build();
        }
        if (body.length == 0) {
            return ResponseEntity.badRequest().build();
        }
        IngestResult result = service.ingest(body, signature, eventId, Instant.now());
        return switch (result) {
            case ACCEPTED, DUPLICATE -> ResponseEntity.ok().build();
            case UNAUTHORIZED -> ResponseEntity.status(HttpStatus.UNAUTHORIZED).build();
            case BAD_REQUEST -> ResponseEntity.badRequest().build();
        };
    }
}
