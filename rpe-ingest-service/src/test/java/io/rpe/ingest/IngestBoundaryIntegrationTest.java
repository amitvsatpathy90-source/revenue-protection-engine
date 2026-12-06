package io.rpe.ingest;

import com.nimbusds.jose.JOSEException;
import com.nimbusds.jose.JWSAlgorithm;
import com.nimbusds.jose.JWSHeader;
import com.nimbusds.jose.crypto.RSASSASigner;
import com.nimbusds.jose.jwk.JWKSet;
import com.nimbusds.jose.jwk.RSAKey;
import com.nimbusds.jose.jwk.gen.RSAKeyGenerator;
import com.nimbusds.jwt.JWTClaimsSet;
import com.nimbusds.jwt.SignedJWT;
import com.sun.net.httpserver.HttpServer;
import io.rpe.ingest.testsupport.WebhookBodies;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.test.context.DynamicPropertyRegistry;
import org.springframework.test.context.DynamicPropertySource;
import org.testcontainers.junit.jupiter.Container;
import org.testcontainers.junit.jupiter.Testcontainers;
import org.testcontainers.postgresql.PostgreSQLContainer;
import org.testcontainers.utility.DockerImageName;

import javax.crypto.Mac;
import javax.crypto.spec.SecretKeySpec;
import java.io.IOException;
import java.net.InetSocketAddress;
import java.net.ServerSocket;
import java.net.URI;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.nio.charset.StandardCharsets;
import java.time.Instant;
import java.util.Date;
import java.util.HexFormat;
import java.util.Map;
import java.util.UUID;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * Full-application boundary check (ADR-19, ADR-33): actuator auth matrix on the management port, webhook edge
 * behaviour on the public port, and trace-context capture on a real signed request (ADR-25).
 * No broker: the poller is parked by a long settle delay, so rows stay PENDING.
 */
@SpringBootTest(webEnvironment = SpringBootTest.WebEnvironment.DEFINED_PORT)
@Testcontainers(disabledWithoutDocker = true)
class IngestBoundaryIntegrationTest {

    private static final String ISSUER = "http://rpe-it-issuer";
    private static final String AUDIENCE = "rpe-actuator";
    private static final String SECRET = WebhookBodies.SECRET;
    private static final HttpClient HTTP = HttpClient.newHttpClient();

    private static final RSAKey KEY;
    private static final HttpServer JWKS;
    private static final int WEB_PORT;
    private static final int MGMT_PORT;

    // RSA key, JWKS server and free ports are created before the Spring context reads the properties
    static {
        try {
            KEY = new RSAKeyGenerator(2048).keyID("it-key").generate();
            JWKS = HttpServer.create(new InetSocketAddress("localhost", 0), 0);
            byte[] jwks = new JWKSet(KEY.toPublicJWK()).toString().getBytes(StandardCharsets.UTF_8);
            JWKS.createContext("/jwks.json", exchange -> {
                exchange.getResponseHeaders().add("Content-Type", "application/json");
                exchange.sendResponseHeaders(200, jwks.length);
                exchange.getResponseBody().write(jwks);
                exchange.close();
            });
            JWKS.start();
            WEB_PORT = freePort();
            MGMT_PORT = freePort();
        } catch (IOException | JOSEException e) {
            throw new IllegalStateException(e);
        }
    }

    @Container
    static final PostgreSQLContainer POSTGRES =
            new PostgreSQLContainer(DockerImageName.parse("postgres:16.3"))
                    .withDatabaseName("rpe")
                    .withUsername("rpe")
                    .withPassword("rpe_test");

    /**
     * Points the app at the container, the in-test JWKS and the generated ports; parks the poller and Kafka.
     */
    @DynamicPropertySource
    static void properties(DynamicPropertyRegistry r) {
        r.add("server.port", () -> WEB_PORT);
        r.add("management.server.port", () -> MGMT_PORT);
        r.add("spring.datasource.url", POSTGRES::getJdbcUrl);
        r.add("spring.datasource.username", POSTGRES::getUsername);
        r.add("spring.datasource.password", POSTGRES::getPassword);
        r.add("spring.kafka.bootstrap-servers", () -> "localhost:1");   // never contacted: poller is parked
        r.add("rpe.security.oauth2.issuer", () -> ISSUER);
        r.add("rpe.security.oauth2.audience", () -> AUDIENCE);
        r.add("rpe.security.oauth2.jwk-set-uri",
                () -> "http://localhost:" + JWKS.getAddress().getPort() + "/jwks.json");
        r.add("ingest.razorpay.webhook-secret", () -> SECRET);
        r.add("ingest.max-event-age", () -> "36500d");      // fixture bodies carry a 2023 timestamp
        r.add("ingest.poller.settle-delay", () -> "1h");    // rows stay PENDING, no broker send
    }

    @Autowired
    JdbcTemplate jdbc;

    // ---- management port: ADR-19 matrix ----

    /**
     * Liveness and readiness answer 200 without a token.
     */
    @Test
    void probesArePublic() throws Exception {
        assertThat(mgmt("/actuator/health/liveness", null).statusCode()).isEqualTo(200);
        assertThat(mgmt("/actuator/health/readiness", null).statusCode()).isEqualTo(200);
    }

    /**
     * /actuator/health is 401 without a token and 200 with any valid one.
     */
    @Test
    void healthNeedsAnyValidToken() throws Exception {
        assertThat(mgmt("/actuator/health", null).statusCode()).isEqualTo(401);
        assertThat(mgmt("/actuator/health", valid()).statusCode()).isEqualTo(200);
    }

    /**
     * Missing, malformed, wrong-audience and expired tokens give 401; a valid token without metrics:scrape gives 403.
     */
    @Test
    void prometheusEnforcesSignatureAudienceExpiryAndScope() throws Exception {
        assertThat(mgmt("/actuator/prometheus", null).statusCode()).isEqualTo(401);
        assertThat(mgmt("/actuator/prometheus", "not-a-jwt").statusCode()).isEqualTo(401);
        assertThat(mgmt("/actuator/prometheus", token("other-service", "metrics:scrape", later())).statusCode())
                .isEqualTo(401);
        assertThat(mgmt("/actuator/prometheus", token(AUDIENCE, "metrics:scrape", Instant.now().minusSeconds(300)))
                .statusCode()).isEqualTo(401);
        assertThat(mgmt("/actuator/prometheus", token(AUDIENCE, "other:scope", later())).statusCode())
                .isEqualTo(403);
    }

    /**
     * A scoped token gets 200 and the poller counters and backlog gauges appear in the output.
     */
    @Test
    void prometheusExportsTheIngestMetrics() throws Exception {
        HttpResponse<String> response = mgmt("/actuator/prometheus", valid());

        assertThat(response.statusCode()).isEqualTo(200);
        assertThat(response.body()).contains("rpe_ingest_inbox_pending", "rpe_ingest_inbox_published_total",
                "rpe_ingest_publish_failures_total");
    }

    /**
     * /actuator/env is 401 for anonymous callers (authentication runs first) and 404 for authenticated ones.
     */
    @Test
    void unexposedEndpointIsHiddenBehindAuthentication() throws Exception {
        assertThat(mgmt("/actuator/env", null).statusCode()).isEqualTo(401);
        assertThat(mgmt("/actuator/env", valid()).statusCode()).isEqualTo(404);
    }

    /**
     * The webhook port never serves a 200 actuator response, with or without a token.
     */
    @Test
    void publicPortDoesNotServeTheActuator() throws Exception {
        assertThat(call("GET", WEB_PORT, "/actuator/prometheus", null, null).statusCode()).isEqualTo(401);
        assertThat(call("GET", WEB_PORT, "/actuator/prometheus", valid(), null).statusCode()).isNotEqualTo(200);
    }

    // ---- public port: webhook edge ----

    /**
     * Bad signature 401, wrong method 405, unknown path 403, empty body 400, body over the cap 413.
     */
    @Test
    void webhookEdgeRejectsBadRequestsWithStableStatuses() throws Exception {
        byte[] body = WebhookBodies.captured().getBytes(StandardCharsets.UTF_8);

        assertThat(call("POST", WEB_PORT, "/webhooks/razorpay", null, body,
                "X-Razorpay-Signature", "0".repeat(64), "X-Razorpay-Event-Id", eventId()).statusCode())
                .isEqualTo(401);                                                    // bad signature
        assertThat(call("GET", WEB_PORT, "/webhooks/razorpay", null, null).statusCode()).isEqualTo(405);
        assertThat(call("GET", WEB_PORT, "/nothing", null, null).statusCode()).isEqualTo(403);
        assertThat(call("POST", WEB_PORT, "/webhooks/razorpay", null, new byte[0]).statusCode()).isEqualTo(400);
        assertThat(call("POST", WEB_PORT, "/webhooks/razorpay", null, new byte[70_000]).statusCode())
                .isEqualTo(413);                                                    // over the 64KB cap
    }

    /**
     * A correctly signed event returns 200 and is stored PENDING with a sampled traceparent (ADR-25).
     */
    @Test
    void signedCapturedEventIsStoredPendingWithTheWebhookTraceContext() throws Exception {
        String eventId = eventId();
        byte[] body = WebhookBodies.captured().getBytes(StandardCharsets.UTF_8);

        HttpResponse<String> response = call("POST", WEB_PORT, "/webhooks/razorpay", null, body,
                "X-Razorpay-Signature", hmacHex(body), "X-Razorpay-Event-Id", eventId);

        assertThat(response.statusCode()).isEqualTo(200);
        Map<String, Object> row = jdbc.queryForMap(
                "SELECT status, traceparent FROM ingest.inbox WHERE event_id = ?", eventId);
        assertThat(row).containsEntry("status", "PENDING");

        String traceparent = (String) row.get("traceparent");
        assertThat(traceparent).matches("00-[0-9a-f]{32}-[0-9a-f]{16}-[0-9a-f]{2}");

        int flags = Integer.parseInt(traceparent.substring(traceparent.length() - 2), 16);
        assertThat(flags & 0x01).as("sampled bit").isEqualTo(1);   // 0x02 = random-trace-id (W3C Level 2)
    }

    // ---- helpers ----

    private static HttpResponse<String> mgmt(String path, String bearer) throws Exception {
        return call("GET", MGMT_PORT, path, bearer, null);
    }

    /**
     * @param bearer token or null; @param headers alternating name, value; @return the response with a String body
     */
    private static HttpResponse<String> call(String method, int port, String path, String bearer, byte[] body,
                                             String... headers) throws Exception {
        HttpRequest.Builder b = HttpRequest.newBuilder(URI.create("http://localhost:" + port + path))
                .method(method, body == null ? HttpRequest.BodyPublishers.noBody()
                        : HttpRequest.BodyPublishers.ofByteArray(body));
        if (bearer != null) {
            b.header("Authorization", "Bearer " + bearer);
        }
        for (int i = 0; i < headers.length; i += 2) {
            b.header(headers[i], headers[i + 1]);
        }
        return HTTP.send(b.build(), HttpResponse.BodyHandlers.ofString());
    }

    private static String valid() throws JOSEException {
        return token(AUDIENCE, "metrics:scrape", later());
    }

    private static Instant later() {
        return Instant.now().plusSeconds(600);
    }

    /**
     * @param audience aud claim; @param scope space-delimited scope claim; @param expiry exp claim; @return RS256 JWT signed with the in-test key
     */
    private static String token(String audience, String scope, Instant expiry) throws JOSEException {
        JWTClaimsSet claims = new JWTClaimsSet.Builder().issuer(ISSUER).subject("it").audience(audience)
                .claim("scope", scope).issueTime(new Date()).expirationTime(Date.from(expiry)).build();
        SignedJWT jwt = new SignedJWT(new JWSHeader.Builder(JWSAlgorithm.RS256).keyID(KEY.getKeyID()).build(), claims);
        jwt.sign(new RSASSASigner(KEY));
        return jwt.serialize();
    }

    /**
     * Hex HMAC-SHA256 of the raw body with the webhook secret, as the gateway computes it.
     */
    private static String hmacHex(byte[] body) throws Exception {
        Mac mac = Mac.getInstance("HmacSHA256");
        mac.init(new SecretKeySpec(SECRET.getBytes(StandardCharsets.UTF_8), "HmacSHA256"));
        return HexFormat.of().formatHex(mac.doFinal(body));
    }

    private static String eventId() {
        return "evt_it_" + UUID.randomUUID();
    }

    /**
     * Reserves and releases an ephemeral port; a small race is accepted in tests.
     */
    private static int freePort() throws IOException {
        try (ServerSocket s = new ServerSocket(0)) {
            return s.getLocalPort();
        }
    }
}
