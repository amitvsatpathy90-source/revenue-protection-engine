package io.rpe.ingest.poller;

import io.micrometer.core.instrument.simple.SimpleMeterRegistry;
import io.rpe.ingest.observability.TraceContextReader;
import org.apache.kafka.common.errors.InterruptException;
import org.junit.jupiter.api.Test;

import java.time.Clock;
import java.time.Duration;
import java.time.Instant;
import java.time.ZoneOffset;
import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.TimeoutException;
import java.util.function.Consumer;

import static org.junit.jupiter.api.Assertions.*;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

class InboxPollerTest {

    private static final Instant NOW = Instant.parse("2026-11-22T10:00:00Z");
    private static final Clock CLOCK = Clock.fixed(NOW, ZoneOffset.UTC);
    private static final Duration SETTLE = Duration.ofSeconds(2);
    private static final Duration INTERVAL = Duration.ofMillis(10);
    private static final Duration BUDGET = Duration.ofSeconds(10);
    private static final Duration STATS_INTERVAL = Duration.ofSeconds(10);

    private static final class FakeStore implements PendingEventStore {
        final List<PendingEvent> pending = new ArrayList<>();
        final List<Long> published = new CopyOnWriteArrayList<>();
        boolean lockHeldElsewhere;
        RuntimeException cycleFailure;   // thrown by every cycle, like a database outage
        boolean statsFail;
        Instant lastCutoff;

        @Override
        public PendingStats pendingStats() {
            if (statsFail) {
                throw new IllegalStateException("stats query failed");
            }
            List<PendingEvent> open = pending.stream().filter(e -> !published.contains(e.id())).toList();
            Instant oldest = open.stream().map(PendingEvent::receivedAt).min(Instant::compareTo).orElse(null);
            return new PendingStats(open.size(), oldest);
        }

        @Override
        public boolean inPublisherTransaction(Consumer<Batch> work) {
            if (cycleFailure != null) {
                throw cycleFailure;
            }
            if (lockHeldElsewhere) {
                return false;
            }
            List<Long> committed = List.copyOf(published);
            try {
                work.accept(new Batch() {
                    @Override
                    public List<PendingEvent> next(Instant cutoff, int limit) {
                        lastCutoff = cutoff;
                        return pending.stream()
                                .filter(e -> !published.contains(e.id())
                                        && !e.receivedAt().isAfter(cutoff))
                                .limit(limit)
                                .toList();
                    }

                    @Override
                    public void markPublished(long id, Instant at) {
                        published.add(id);
                    }
                });
            } catch (RuntimeException e) {
                published.clear();              // simulate rollback of the cycle's marks
                published.addAll(committed);
                throw e;
            }
            return true;
        }
    }

    private static final class FakePublisher implements EventPublisher {
        record Sent(String key, String json, Instant timestamp) {
        }

        final List<Sent> sent = new CopyOnWriteArrayList<>();
        Long failOnIndex;       // 0-based send attempt that fails
        boolean interrupt;      // failure is an InterruptedException instead of a broker error
        boolean kafkaInterrupt; // failure is Kafka's unchecked InterruptException
        boolean timeout;        // failure is the client-side send timeout
        Runnable onPublish = () -> {
        };   // lets a test advance time during a send
        volatile Thread lastThread;
        private int attempts;

        @Override
        public void publish(String key, String json, Instant timestamp)
                throws InterruptedException, ExecutionException, TimeoutException {
            lastThread = Thread.currentThread();
            onPublish.run();
            if (failOnIndex != null && attempts++ == failOnIndex) {
                if (interrupt) {
                    throw new InterruptedException("stop");
                }
                if (kafkaInterrupt) {
                    throw new InterruptException(new InterruptedException("stop"));
                }
                if (timeout) {
                    throw new TimeoutException("send timed out");
                }
                throw new ExecutionException(new IllegalStateException("broker down"));
            }
            sent.add(new Sent(key, json, timestamp));
        }
    }

    /**
     * Manually advanced monotonic source; makes the cycle budget deterministic.
     */
    private static final class ManualTicker implements MonotonicTicker {
        private long nanos;

        void advance(Duration d) {
            nanos += d.toNanos();
        }

        @Override
        public long nanos() {
            return nanos;
        }
    }

    private final FakeStore store = new FakeStore();
    private final FakePublisher publisher = new FakePublisher();
    private static final String TRACEPARENT = "00-0af7651916cd43dd8448eb211c80319c-b7ad6b7169203331-01";

    private final TraceContextReader trace = mock(TraceContextReader.class);   // restore() returns null: no-op scope
    private final SimpleMeterRegistry registry = new SimpleMeterRegistry();
    private final InboxPoller poller =
            new InboxPoller(store, publisher, CLOCK, System::nanoTime, INTERVAL, SETTLE, 50, BUDGET,
                    STATS_INTERVAL, registry, trace);

    private static PendingEvent event(long id, String account, long secondsBeforeNow) {
        return new PendingEvent(id, account, "{\"eventId\":\"pay_" + id + "\"}",
                NOW.minusSeconds(secondsBeforeNow));
    }

    @Test
    void publishesOldestFirstWithReceivedAtAsRecordTimestamp() {
        store.pending.add(event(1, "acc-1", 600));    // received 10 minutes ago: backlog
        store.pending.add(event(2, "acc-1", 300));

        assertEquals(2, poller.runOnce());

        assertEquals(List.of(1L, 2L), store.published);
        assertEquals("acc-1", publisher.sent.getFirst().key());
        assertEquals("{\"eventId\":\"pay_1\"}", publisher.sent.get(0).json());
        assertEquals(NOW.minusSeconds(600), publisher.sent.get(0).timestamp());   // not the send time
        assertEquals(NOW.minusSeconds(300), publisher.sent.get(1).timestamp());
    }

    @Test
    void stopsAtFirstFailureSoLaterRowsDoNotOvertake() {
        store.pending.add(event(1, "acc-1", 600));
        store.pending.add(event(2, "acc-1", 500));
        store.pending.add(event(3, "acc-2", 400));
        publisher.failOnIndex = 1L;                  // the second send fails

        assertEquals(1, poller.runOnce());

        assertEquals(List.of(1L), store.published);  // acknowledged row 1 is kept; rows 2 and 3 stay PENDING
        assertEquals(1, publisher.sent.size());
    }

    @Test
    void failedRowIsRetriedNextCycle() {
        store.pending.add(event(1, "acc-1", 600));
        publisher.failOnIndex = 0L;

        assertEquals(0, poller.runOnce());
        assertEquals(1, poller.runOnce());           // broker recovered
        assertEquals(List.of(1L), store.published);
    }

    @Test
    void skipsWhenAnotherInstanceHoldsTheLock() {
        store.pending.add(event(1, "acc-1", 600));
        store.lockHeldElsewhere = true;

        assertEquals(0, poller.runOnce());
        assertTrue(publisher.sent.isEmpty());
    }

    @Test
    void onlyRowsOlderThanSettleDelayArePublished() {
        store.pending.add(event(1, "acc-1", 10));    // settled
        store.pending.add(event(2, "acc-1", 1));     // inside the 2s settle window

        assertEquals(1, poller.runOnce());

        assertEquals(NOW.minus(SETTLE), store.lastCutoff);
        assertEquals(List.of(1L), store.published);
    }

    @Test
    void nothingPendingPublishesNothing() {
        assertEquals(0, poller.runOnce());
        assertNotNull(store.lastCutoff);       // the cycle still ran under the lock
    }

    @Test
    void stopsWhenCycleBudgetIsExhausted() {
        ManualTicker ticker = new ManualTicker();
        publisher.onPublish = () -> ticker.advance(Duration.ofSeconds(6));   // each send takes 6s
        InboxPoller budgeted = new InboxPoller(store, publisher, CLOCK, ticker, INTERVAL, SETTLE, 50, BUDGET,
                STATS_INTERVAL, registry, trace);
        store.pending.add(event(1, "acc-1", 600));
        store.pending.add(event(2, "acc-1", 500));
        store.pending.add(event(3, "acc-1", 400));

        assertEquals(2, budgeted.runOnce());         // row 3 is checked at 12s, past the 10s budget

        assertEquals(List.of(1L, 2L), store.published);   // row 3 waits for the next cycle
    }

    @Test
    void interruptedSendRollsBackTheCycleAndRestoresTheFlag() {
        store.pending.add(event(1, "acc-1", 600));
        store.pending.add(event(2, "acc-1", 500));
        publisher.failOnIndex = 1L;                  // row 1 acknowledged, then interrupted on row 2
        publisher.interrupt = true;

        assertThrows(IllegalStateException.class, poller::runOnce);

        assertTrue(Thread.interrupted());            // flag restored; also clears it for later tests
        assertTrue(store.published.isEmpty());       // no marks committed: the cycle rolled back
    }

    @Test
    void kafkaInterruptExceptionAlsoRollsBackTheCycle() {
        store.pending.add(event(1, "acc-1", 600));
        store.pending.add(event(2, "acc-1", 500));
        publisher.failOnIndex = 1L;
        publisher.kafkaInterrupt = true;

        assertThrows(IllegalStateException.class, poller::runOnce);

        assertTrue(Thread.interrupted());            // flag restored; clears it for later tests
        assertTrue(store.published.isEmpty());
    }

    @Test
    void lifecycleRunsOnNamedPlatformThreadAndStops() throws Exception {
        store.pending.add(event(1, "acc-1", 600));

        poller.start();
        assertTrue(poller.isRunning());
        long deadline = System.nanoTime() + 2_000_000_000L;
        while (store.published.isEmpty() && System.nanoTime() < deadline) {
            Thread.sleep(10);
        }
        poller.stop();

        assertEquals(List.of(1L), store.published);
        assertFalse(poller.isRunning());
        assertFalse(publisher.lastThread.isVirtual());                       // ADR-01
        assertEquals("rpe-ingest-publisher", publisher.lastThread.getName());
        assertFalse(publisher.lastThread.isAlive());                         // bounded stop joined the loop
    }

    @Test
    void publishesUnderTheRestoredTraceContextAndClosesTheScope() {
        TraceContextReader.Scope scope = mock(TraceContextReader.Scope.class);
        when(trace.restore(TRACEPARENT, "k=v", "rpe.inbox.publish")).thenReturn(scope);
        store.pending.add(new PendingEvent(1, "acc-1", "{}", NOW.minusSeconds(600), TRACEPARENT, "k=v"));
        publisher.onPublish = () -> verify(trace).restore(TRACEPARENT, "k=v", "rpe.inbox.publish");   // before the send

        assertEquals(1, poller.runOnce());

        verify(scope).close();
    }

    @Test
    void failedSendStillClosesTheRestoredScope() {
        TraceContextReader.Scope scope = mock(TraceContextReader.Scope.class);
        when(trace.restore(any(), any(), any())).thenReturn(scope);
        store.pending.add(new PendingEvent(1, "acc-1", "{}", NOW.minusSeconds(600), TRACEPARENT, null));
        publisher.failOnIndex = 0L;

        assertEquals(0, poller.runOnce());

        verify(scope).close();
    }

    private double counter(String name, String... tags) {
        return registry.get(name).tags(tags).counter().count();
    }

    private double gauge(String name) {
        return registry.get(name).gauge().value();
    }

    @Test
    void publishedCounterCountsOnlyCommittedRows() {
        store.pending.add(event(1, "acc-1", 600));
        store.pending.add(event(2, "acc-1", 500));

        poller.runOnce();

        assertEquals(2, counter("rpe.ingest.inbox.published"));
        assertEquals(0, counter("rpe.ingest.publish.failures", "reason", "kafka"));
        assertEquals(0, counter("rpe.ingest.publish.failures", "reason", "timeout"));
    }

    @Test
    void publishedCounterStaysZeroWhenAnotherInstanceHoldsTheLock() {
        store.pending.add(event(1, "acc-1", 600));
        store.lockHeldElsewhere = true;

        poller.runOnce();

        assertEquals(0, counter("rpe.ingest.inbox.published"));
    }

    @Test
    void publishedCounterStaysZeroWhenTheCycleRollsBack() {
        store.pending.add(event(1, "acc-1", 600));
        store.pending.add(event(2, "acc-1", 500));
        publisher.failOnIndex = 1L;
        publisher.interrupt = true;

        assertThrows(IllegalStateException.class, poller::runOnce);
        Thread.interrupted();   // clear the restored flag for later tests

        assertEquals(0, counter("rpe.ingest.inbox.published"));
        assertEquals(0, counter("rpe.ingest.publish.failures", "reason", "kafka"));   // interrupts are not failures
    }

    @Test
    void brokerFailureIncrementsTheKafkaReason() {
        store.pending.add(event(1, "acc-1", 600));
        publisher.failOnIndex = 0L;

        poller.runOnce();

        assertEquals(1, counter("rpe.ingest.publish.failures", "reason", "kafka"));
        assertEquals(0, counter("rpe.ingest.publish.failures", "reason", "timeout"));
        assertEquals(0, counter("rpe.ingest.inbox.published"));
    }

    @Test
    void sendTimeoutIncrementsTheTimeoutReason() {
        store.pending.add(event(1, "acc-1", 600));
        publisher.failOnIndex = 0L;
        publisher.timeout = true;

        poller.runOnce();

        assertEquals(1, counter("rpe.ingest.publish.failures", "reason", "timeout"));
        assertEquals(0, counter("rpe.ingest.publish.failures", "reason", "kafka"));
    }

    @Test
    void failedCycleIsCountedWhileRunningAndNotWhileStopping() throws Exception {
        store.cycleFailure = new IllegalStateException("db down");

        poller.recordCycleFailure(store.cycleFailure);   // not started: stop() interrupts look like this
        assertEquals(0, counter("rpe.ingest.poller.cycle.failures"));

        poller.start();
        long deadline = System.nanoTime() + 2_000_000_000L;
        while (counter("rpe.ingest.poller.cycle.failures") < 1 && System.nanoTime() < deadline) {
            Thread.sleep(10);
        }
        poller.stop();

        assertTrue(counter("rpe.ingest.poller.cycle.failures") >= 1);
    }

    @Test
    void backlogGaugesReportCountAndOldestAge() {
        store.pending.add(event(1, "acc-1", 600));
        store.pending.add(event(2, "acc-1", 300));

        poller.refreshStatsIfDue();

        assertEquals(2, gauge("rpe.ingest.inbox.pending"));
        assertEquals(600.0, gauge("rpe.ingest.inbox.pending.oldest.age"));
    }

    @Test
    void emptyBacklogReportsZero() {
        poller.refreshStatsIfDue();

        assertEquals(0, gauge("rpe.ingest.inbox.pending"));
        assertEquals(0.0, gauge("rpe.ingest.inbox.pending.oldest.age"));
    }

    @Test
    void statsRefreshIsThrottledToTheInterval() {
        ManualTicker ticker = new ManualTicker();
        SimpleMeterRegistry own = new SimpleMeterRegistry();   // gauge ids are unique per registry
        InboxPoller throttled = new InboxPoller(store, publisher, CLOCK, ticker, INTERVAL, SETTLE, 50, BUDGET,
                STATS_INTERVAL, own, trace);
        store.pending.add(event(1, "acc-1", 600));
        throttled.refreshStatsIfDue();
        store.pending.add(event(2, "acc-1", 300));

        ticker.advance(Duration.ofSeconds(9));
        throttled.refreshStatsIfDue();
        assertEquals(1, own.get("rpe.ingest.inbox.pending").gauge().value());   // inside the interval: cached

        ticker.advance(Duration.ofSeconds(1));
        throttled.refreshStatsIfDue();
        assertEquals(2, own.get("rpe.ingest.inbox.pending").gauge().value());   // interval elapsed: refreshed
    }

    @Test
    void failedStatsRefreshKeepsTheLastValues() {
        ManualTicker ticker = new ManualTicker();
        SimpleMeterRegistry own = new SimpleMeterRegistry();
        InboxPoller flaky = new InboxPoller(store, publisher, CLOCK, ticker, INTERVAL, SETTLE, 50, BUDGET,
                STATS_INTERVAL, own, trace);
        store.pending.add(event(1, "acc-1", 600));
        flaky.refreshStatsIfDue();

        store.statsFail = true;
        ticker.advance(STATS_INTERVAL);
        flaky.refreshStatsIfDue();

        assertEquals(1, own.get("rpe.ingest.inbox.pending").gauge().value());
        assertEquals(600.0, own.get("rpe.ingest.inbox.pending.oldest.age").gauge().value());
    }
}
