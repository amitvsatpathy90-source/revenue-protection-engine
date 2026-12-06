package io.rpe.ingest.poller;

import io.micrometer.core.instrument.simple.SimpleMeterRegistry;
import io.rpe.ingest.inbox.InboxRecord;
import io.rpe.ingest.inbox.InboxStatus;
import io.rpe.ingest.inbox.JdbcInboxRepository;
import io.rpe.ingest.observability.TraceCarrier;
import io.rpe.ingest.observability.TraceContextReader;
import io.rpe.ingest.observability.TraceContextWriter;
import org.flywaydb.core.Flyway;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.jdbc.datasource.DataSourceTransactionManager;
import org.springframework.jdbc.datasource.DriverManagerDataSource;
import org.springframework.transaction.support.TransactionTemplate;
import org.testcontainers.junit.jupiter.Container;
import org.testcontainers.junit.jupiter.Testcontainers;
import org.testcontainers.postgresql.PostgreSQLContainer;
import org.testcontainers.utility.DockerImageName;

import javax.sql.DataSource;
import java.time.Clock;
import java.time.Duration;
import java.time.Instant;
import java.time.ZoneOffset;
import java.util.ArrayList;
import java.util.List;
import java.util.Objects;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.TimeUnit;

import static org.assertj.core.api.Assertions.assertThat;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.when;

/**
 * Inbox schema (V3), dedup constraints, publisher lock and cycle rollback against real PostgreSQL (ADR-33, ADR-25).
 */
@Testcontainers(disabledWithoutDocker = true)
class InboxPostgresIntegrationTest {

    private static final Instant NOW = Instant.parse("2026-12-06T10:00:00Z");
    private static final Clock CLOCK = Clock.fixed(NOW, ZoneOffset.UTC);
    private static final String TRACEPARENT = "00-0af7651916cd43dd8448eb211c80319c-b7ad6b7169203331-01";

    @Container
    static final PostgreSQLContainer POSTGRES =
            new PostgreSQLContainer(DockerImageName.parse("postgres:16.3"))
                    .withDatabaseName("rpe")
                    .withUsername("rpe")
                    .withPassword("rpe_test");

    private static JdbcTemplate jdbc;
    private static JdbcPendingEventStore store;

    private final TraceContextWriter writer = mock(TraceContextWriter.class);

    /**
     * Applies the production migrations, same schema and history table as application.yml.
     */
    @BeforeAll
    static void migrate() {
        DataSource ds = new DriverManagerDataSource(POSTGRES.getJdbcUrl(), POSTGRES.getUsername(),
                POSTGRES.getPassword());
        Flyway.configure().dataSource(ds).schemas("ingest").table("flyway_schema_history_ingest")
                .locations("classpath:db/migration").load().migrate();
        jdbc = new JdbcTemplate(ds);
        store = new JdbcPendingEventStore(jdbc, new TransactionTemplate(new DataSourceTransactionManager(ds)));
    }

    /**
     * Each test starts from an empty inbox with the id sequence reset.
     */
    @BeforeEach
    void clean() {
        jdbc.update("TRUNCATE ingest.inbox RESTART IDENTITY");
    }

    /**
     * V3 ran against a real database: both columns exist and the history row is successful.
     */
    @Test
    void v3AddsTheTraceColumnsAndIsRecordedAsApplied() {
        List<String> columns = jdbc.queryForList("""
                SELECT column_name FROM information_schema.columns
                WHERE table_schema = 'ingest' AND table_name = 'inbox'
                  AND column_name IN ('traceparent', 'tracestate')""", String.class);
        Integer applied = jdbc.queryForObject(
                "SELECT count(*) FROM ingest.flyway_schema_history_ingest WHERE version = '3' AND success",
                Integer.class);

        assertThat(columns).containsExactlyInAnyOrder("traceparent", "tracestate");
        assertThat(applied).isEqualTo(1);
    }

    /**
     * The stored traceparent and tracestate are read back unchanged by the poller's scan.
     */
    @Test
    void traceContextSurvivesTheInboxRoundTrip() {
        insert("evt_1", "pay_1", new TraceCarrier(TRACEPARENT, "k=v"), 600);

        PendingEvent row = scan().getFirst();

        assertThat(row.traceparent()).isEqualTo(TRACEPARENT);
        assertThat(row.tracestate()).isEqualTo("k=v");
    }

    /**
     * Rows inserted without a context (legacy or untraced) read back as null, never as empty strings.
     */
    @Test
    void rowWithoutTraceContextReadsBackAsNull() {
        insert("evt_1", "pay_1", TraceCarrier.EMPTY, 600);

        PendingEvent row = scan().getFirst();

        assertThat(row.traceparent()).isNull();
        assertThat(row.tracestate()).isNull();
    }

    /**
     * ON CONFLICT DO NOTHING covers both the unique event id and the one-forwarded-row-per-payment index.
     */
    @Test
    void duplicateDeliveryAndDuplicatePaymentAreNotInserted() {
        assertTrue(insert("evt_1", "pay_1", TraceCarrier.EMPTY, 600));
        assertFalse(insert("evt_1", "pay_2", TraceCarrier.EMPTY, 600));   // same delivery id
        assertFalse(insert("evt_2", "pay_1", TraceCarrier.EMPTY, 600));   // same payment, new delivery id

        assertThat(count("PENDING")).isEqualTo(1);
    }

    /**
     * A second connection gets false and runs no work while another holds the advisory lock; it is free after commit.
     */
    @Test
    void secondInstanceSkipsTheCycleWhileTheLockIsHeld() throws Exception {
        CountDownLatch entered = new CountDownLatch(1);
        CountDownLatch release = new CountDownLatch(1);
        try (ExecutorService pool = Executors.newSingleThreadExecutor()) {
            try {
                Future<Boolean> holder = pool.submit(() -> store.inPublisherTransaction(batch -> {
                    entered.countDown();
                    awaitQuietly(release);
                }));
                assertTrue(entered.await(5, TimeUnit.SECONDS));

                boolean[] ran = {false};
                assertFalse(store.inPublisherTransaction(batch -> ran[0] = true));   // other connection holds the lock
                assertFalse(ran[0]);

                release.countDown();
                assertTrue(holder.get(5, TimeUnit.SECONDS));
            } finally {
                release.countDown();   // pool.close() waits for the holder, so it must be released
            }
        }
        assertTrue(store.inPublisherTransaction(batch -> {
        }));   // lock is free again after commit
    }

    /**
     * An interrupt on the second send rolls back the first row's mark too and frees the lock (ADR-33 residual risk).
     */
    @Test
    void interruptRollsBackTheWholeCycleAndReleasesTheLock() {
        insert("evt_1", "pay_1", TraceCarrier.EMPTY, 600);
        insert("evt_2", "pay_2", TraceCarrier.EMPTY, 500);
        int[] sends = {0};
        EventPublisher interruptOnSecond = (key, json, ts) -> {
            if (++sends[0] == 2) {
                throw new InterruptedException("stop");
            }
        };

        assertThrows(IllegalStateException.class, poller(interruptOnSecond)::runOnce);
        assertTrue(Thread.interrupted());   // poller restored the flag; clear it before further JDBC

        assertThat(count("PENDING")).isEqualTo(2);     // first row's mark was rolled back too
        assertThat(count("PUBLISHED")).isZero();
        assertTrue(store.inPublisherTransaction(batch -> {
        }));   // advisory xact lock released by rollback
    }

    /**
     * A broker failure stops the batch; rows already acknowledged are committed as PUBLISHED, the rest stay PENDING.
     */
    @Test
    void failedSendCommitsOnlyTheAcknowledgedRows() {
        insert("evt_1", "pay_1", TraceCarrier.EMPTY, 600);
        insert("evt_2", "pay_2", TraceCarrier.EMPTY, 500);
        int[] sends = {0};
        EventPublisher failOnSecond = (key, json, ts) -> {
            if (++sends[0] == 2) {
                throw new ExecutionException(new IllegalStateException("broker down"));
            }
        };

        int published = poller(failOnSecond).runOnce();

        assertThat(published).isEqualTo(1);
        assertThat(count("PUBLISHED")).isEqualTo(1);
        assertThat(count("PENDING")).isEqualTo(1);
        assertThat(jdbc.queryForObject("SELECT count(*) FROM ingest.inbox WHERE status = 'PUBLISHED' "
                + "AND published_at IS NOT NULL", Integer.class)).isEqualTo(1);
    }

    /**
     * Poller over the real store with a fixed clock, a no-op trace reader and the given publisher.
     */
    private InboxPoller poller(EventPublisher publisher) {
        return new InboxPoller(store, publisher, CLOCK, System::nanoTime, Duration.ofMillis(10),
                Duration.ofSeconds(2), 50, Duration.ofSeconds(10), Duration.ofSeconds(10),
                new SimpleMeterRegistry(), mock(TraceContextReader.class));
    }

    /**
     * Inserts a PENDING row through the production repository; returns false when a unique constraint skipped it.
     */
    private boolean insert(String eventId, String paymentId, TraceCarrier trace, long secondsAgo) {
        when(writer.capture()).thenReturn(trace);
        return new JdbcInboxRepository(jdbc, writer).insert(new InboxRecord(eventId, "payment.captured", paymentId,
                "acc-1", InboxStatus.PENDING, null, "{\"eventId\":\"" + paymentId + "\"}",
                NOW.minusSeconds(secondsAgo)));
    }

    /**
     * Rows the poller would see now, read under the publisher lock.
     */
    private List<PendingEvent> scan() {
        List<PendingEvent> rows = new ArrayList<>();
        store.inPublisherTransaction(batch -> rows.addAll(batch.next(NOW, 10)));
        return rows;
    }

    /**
     * @param status inbox status to count; @return number of rows in that status
     */
    private int count(String status) {
        return Objects.requireNonNull(jdbc.queryForObject(
                "SELECT count(*) FROM ingest.inbox WHERE status = ?", Integer.class, status));
    }

    private static void awaitQuietly(CountDownLatch latch) {
        try {
            if (!latch.await(10, TimeUnit.SECONDS)) {
                throw new IllegalStateException("latch not released within 10s");
            }
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
        }
    }
}
