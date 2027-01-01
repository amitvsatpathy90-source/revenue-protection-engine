package io.rpe.triage.service;

import io.micrometer.core.instrument.Tag;
import io.micrometer.core.instrument.simple.SimpleMeterRegistry;
import io.rpe.triage.TriageTestSupport;
import io.rpe.triage.domain.TriagedAlertMessage;
import io.rpe.triage.inbox.TriageInbox;
import org.junit.jupiter.api.Test;

import java.time.Clock;
import java.time.Duration;
import java.time.Instant;
import java.time.ZoneId;
import java.time.ZoneOffset;
import java.util.UUID;
import java.util.concurrent.atomic.AtomicReference;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/**
 * Pins the {@code triage.verdicts} label contract that the alert rules depend on.
 */
class TriageVerdictMetricsTest {

    private final SimpleMeterRegistry registry = new SimpleMeterRegistry();

    @Test
    void reasonsStayBounded() {
        assertThat(TriageVerdictMetrics.normalize(null)).isEqualTo("none");
        assertThat(TriageVerdictMetrics.normalize("timeout")).isEqualTo("timeout");
        assertThat(TriageVerdictMetrics.normalize("unexpected:NullPointerException")).isEqualTo("unexpected");
        assertThat(TriageVerdictMetrics.normalize("account 4411 failed")).isEqualTo("other");
    }

    @Test
    void seriesArePreRegisteredWithIdenticalTagKeys() {
        new TriageVerdictMetrics(registry);
        new TriageVerdictMetrics(registry);   // service and sweep share one registry

        var meters = registry.find(TriageVerdictMetrics.NAME).counters();
        assertThat(meters).hasSize(3 * TriageVerdictMetrics.REASONS.size()).allSatisfy(c -> {
            assertThat(c.count()).isZero();
            assertThat(c.getId().getTags()).extracting(Tag::getKey)
                    .containsExactlyInAnyOrder("reason", "triage_status");
        });
    }

    @Test
    void sweepCountsRecoveryAndPublishFailureSeparately() {
        var inbox = new TriageTestSupport.InMemoryInbox();
        var publisher = new TriageTestSupport.CapturingPublisher();
        var props = TriageTestSupport.lenientProps();
        var sweep = new PendingTriageSweep(inbox, new DegradedTriageFallback(props), publisher,
                TriageTestSupport.objectMapper(), registry, props);
        inbox.seedPending(UUID.randomUUID(), "acct-1", "geo");
        publisher.failNext = true;

        sweep.sweep();
        assertThat(count(TriageVerdictMetrics.PUBLISH_FAILED)).isEqualTo(1.0);
        assertThat(count(TriagedAlertMessage.STATUS_DEGRADED_RULE_BASED)).isZero();

        sweep.sweep();
        assertThat(count(TriagedAlertMessage.STATUS_DEGRADED_RULE_BASED)).isEqualTo(1.0);
    }

    @Test
    void wholeSweepFailureIsCountedAndRethrown() {
        var props = TriageTestSupport.lenientProps();
        var sweep = new PendingTriageSweep(new DownInbox(), new DegradedTriageFallback(props),
                new TriageTestSupport.CapturingPublisher(), TriageTestSupport.objectMapper(), registry, props);

        assertThatThrownBy(sweep::sweep).isInstanceOf(IllegalStateException.class);
        assertThat(registry.get("triage.sweep.failures").counter().count()).isEqualTo(1.0);
    }

    @Test
    void lastSuccessAdvancesOnlyWhenTheSweepCompletes() {
        var props = TriageTestSupport.lenientProps();
        var now = new AtomicReference<>(Instant.ofEpochSecond(1_000));
        Clock clock = new Clock() {
            @Override
            public ZoneId getZone() {
                return ZoneOffset.UTC;
            }

            @Override
            public Clock withZone(ZoneId zone) {
                return this;
            }

            @Override
            public Instant instant() {
                return now.get();
            }
        };
        var healthy = new PendingTriageSweep(new TriageTestSupport.InMemoryInbox(),
                new DegradedTriageFallback(props), new TriageTestSupport.CapturingPublisher(),
                TriageTestSupport.objectMapper(), registry, props, clock);
        assertThat(lastSuccess(registry)).isEqualTo(1_000);

        now.set(Instant.ofEpochSecond(1_060));
        healthy.sweep();
        assertThat(lastSuccess(registry)).isEqualTo(1_060);

        var downRegistry = new SimpleMeterRegistry();
        var down = new PendingTriageSweep(new DownInbox(), new DegradedTriageFallback(props),
                new TriageTestSupport.CapturingPublisher(), TriageTestSupport.objectMapper(),
                downRegistry, props, clock);
        now.set(Instant.ofEpochSecond(1_500));
        assertThatThrownBy(down::sweep).isInstanceOf(IllegalStateException.class);
        assertThat(lastSuccess(downRegistry)).isEqualTo(1_060);
    }

    private static double lastSuccess(SimpleMeterRegistry meters) {
        return meters.get("triage.sweep.last.success.seconds").gauge().value();
    }

    /** Inbox whose database is unreachable. */
    private static final class DownInbox implements TriageInbox {
        @Override
        public boolean tryInsert(UUID alertId, String accountId, String ruleName) {
            throw new IllegalStateException("db down");
        }

        @Override
        public void markTriaged(UUID alertId, String status, String severity, String json, String version) {
            throw new IllegalStateException("db down");
        }

        @Override
        public int sweepStalePending(Duration staleAfter, int limit, SweepAction action) {
            throw new IllegalStateException("db down");
        }
    }

    private double count(String status) {
        return registry.get(TriageVerdictMetrics.NAME)
                .tags("triage_status", status, "reason", TriageVerdictMetrics.SWEEP_REASON)
                .counter().count();
    }
}
