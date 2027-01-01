package io.rpe.ingest.poller;

import io.micrometer.core.instrument.Counter;
import io.micrometer.core.instrument.Gauge;
import io.micrometer.core.instrument.MeterRegistry;
import io.rpe.ingest.observability.TraceContextReader;
import org.apache.kafka.common.KafkaException;
import org.apache.kafka.common.errors.InterruptException;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.context.SmartLifecycle;
import org.springframework.kafka.listener.AbstractMessageListenerContainer;
import org.springframework.stereotype.Component;

import java.time.Clock;
import java.time.Duration;
import java.time.Instant;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.TimeoutException;

/**
 * Publishes PENDING inbox rows to {@code payment.events} (ADR-33 item 8). One cycle runs in one transaction
 * under the publisher lock, so a single instance publishes at a time. Rows are scanned oldest first and the
 * batch stops at the first failed send. Ordering is best effort, not guaranteed: receive time is not commit
 * order, and the settle delay only narrows that window. A crash between send and commit re-sends the row;
 * detection dedups on eventId.
 *
 * <p>Only rows older than the settle delay are published: two webhooks for one account can commit out of
 * receive order by milliseconds, and the delay lets the earlier one become visible before either is sent.
 *
 * <p>Runs as a {@link SmartLifecycle} on a dedicated platform thread: JDBC must not run on a virtual thread
 * (ADR-01), and the loop stops before the Kafka producer is destroyed (ADR-22).
 *
 * <p>Metrics: send failures, failed cycles and committed rows are counters. The backlog gauges read a cache
 * that the loop thread refreshes at most every {@code stats-interval}, so a scrape never touches the database
 * and a failed refresh keeps the last value (the oldest-age gauge keeps growing).
 *
 * <p>Each send runs under the trace context stored on its inbox row (ADR-25), so the webhook, the inbox wait
 * and the {@code payment.events} produce span form one trace.
 */
@Component
public class InboxPoller implements SmartLifecycle {

    private static final Logger log = LoggerFactory.getLogger(InboxPoller.class);

    /**
     * Stops before the Kafka producer factory is closed (ADR-22; same phase as the relay loop).
     */
    static final int PHASE = AbstractMessageListenerContainer.DEFAULT_PHASE - 10;

    private static final Duration STOP_TIMEOUT = Duration.ofSeconds(10);
    private static final long BATCH_GRACE_MILLIS = 2_000;

    private final PendingEventStore store;
    private final EventPublisher publisher;
    private final Clock clock;
    private final MonotonicTicker ticker;
    private final Duration interval;
    private final Duration settleDelay;
    private final int batchSize;
    private final Duration cycleBudget;

    private final Duration statsInterval;
    private final TraceContextReader traceReader;
    private final Counter publishedRows;
    private final Counter timeoutFailures;
    private final Counter kafkaFailures;
    private final Counter cycleFailures;

    private volatile boolean running;
    private volatile Thread loopThread;

    private volatile long pendingCount;
    private volatile Instant oldestPending;   // null when nothing is pending
    private long lastStatsNanos;              // loop thread only
    private boolean statsPrimed;              // loop thread only

    public InboxPoller(PendingEventStore store,
                       EventPublisher publisher,
                       Clock clock,
                       MonotonicTicker ticker,
                       @Value("${ingest.poller.interval:500ms}") Duration interval,
                       @Value("${ingest.poller.settle-delay:2s}") Duration settleDelay,
                       @Value("${ingest.poller.batch-size:50}") int batchSize,
                       @Value("${ingest.poller.cycle-budget:10s}") Duration cycleBudget,
                       @Value("${ingest.poller.stats-interval:10s}") Duration statsInterval,
                       MeterRegistry registry,
                       TraceContextReader traceReader) {
        this.store = store;
        this.publisher = publisher;
        this.clock = clock;
        this.ticker = ticker;
        this.interval = interval;
        this.settleDelay = settleDelay;
        this.batchSize = batchSize;
        this.cycleBudget = cycleBudget;
        this.statsInterval = statsInterval;
        this.traceReader = traceReader;
        // Pre-registered so rate() works before the first event
        this.publishedRows = registry.counter("rpe.ingest.inbox.published");
        this.timeoutFailures = registry.counter("rpe.ingest.publish.failures", "reason", "timeout");
        this.kafkaFailures = registry.counter("rpe.ingest.publish.failures", "reason", "kafka");
        this.cycleFailures = registry.counter("rpe.ingest.poller.cycle.failures");
        Gauge.builder("rpe.ingest.inbox.pending", this, p -> p.pendingCount).register(registry);
        Gauge.builder("rpe.ingest.inbox.pending.oldest.age", this, InboxPoller::oldestPendingAgeSeconds)
                .baseUnit("seconds").register(registry);
    }

    @Override
    public void start() {
        running = true;
        loopThread = Thread.ofPlatform().name("rpe-ingest-publisher").daemon(true).start(this::loop);
        log.info("inbox publisher started (interval={}, settleDelay={}, batchSize={})",
                interval, settleDelay, batchSize);
    }

    /**
     * Bounded two-step stop (ADR-22): let an in-flight cycle finish, then interrupt, then join the remainder.
     * An interrupted cycle rolls back; its rows stay PENDING and are re-sent (at-least-once).
     */
    @Override
    public void stop() {
        if (!running) {
            return;
        }
        running = false;
        Thread t = loopThread;
        if (t == null) {
            return;
        }
        try {
            t.join(BATCH_GRACE_MILLIS);
            if (t.isAlive()) {
                t.interrupt();
                t.join(Math.max(STOP_TIMEOUT.toMillis() - BATCH_GRACE_MILLIS, 0));
            }
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
        }
        if (t.isAlive()) {
            log.warn("inbox publisher did not stop within {}s; unacknowledged rows stay PENDING",
                    STOP_TIMEOUT.toSeconds());
        } else {
            log.info("inbox publisher stopped");
        }
    }

    @Override
    public boolean isRunning() {
        return running;
    }

    @Override
    public int getPhase() {
        return PHASE;
    }

    /**
     * Loop body; a failed cycle is logged and retried on the next tick.
     */
    private void loop() {
        while (running) {
            try {
                int published = runOnce();
                if (published > 0) {
                    log.info("published {} inbox row(s)", published);
                }
            } catch (RuntimeException e) {
                recordCycleFailure(e);   // rolled back; rows stay PENDING
            }
            refreshStatsIfDue();
            try {
                Thread.sleep(interval.toMillis());   // also exits promptly when interrupted mid-cycle
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
                return;
            }
        }
    }

    /**
     * Logs a failed cycle and counts it unless the poller is stopping (stop() interrupts the in-flight cycle).
     */
    void recordCycleFailure(RuntimeException e) {
        log.warn("inbox publish cycle failed", e);
        if (running) {
            cycleFailures.increment();
        }
    }

    /**
     * Refreshes the backlog cache at most once per stats interval; a failed query keeps the previous values.
     */
    void refreshStatsIfDue() {
        long now = ticker.nanos();
        if (statsPrimed && now - lastStatsNanos < statsInterval.toNanos()) {
            return;
        }
        statsPrimed = true;
        lastStatsNanos = now;   // set before the query so a failing database is not hammered every tick
        try {
            PendingEventStore.PendingStats stats = store.pendingStats();
            pendingCount = stats.count();
            oldestPending = stats.oldestReceivedAt();
        } catch (RuntimeException e) {
            log.warn("inbox backlog stats refresh failed", e);
        }
    }

    /**
     * @return age of the oldest PENDING row in seconds as of the last refresh; 0 when nothing is pending
     */
    private double oldestPendingAgeSeconds() {
        Instant oldest = oldestPending;
        return oldest == null ? 0 : Math.max(0, Duration.between(oldest, clock.instant()).toMillis() / 1000.0);
    }

    /**
     * Publishes one batch under the publisher lock.
     *
     * @return number of rows published and marked in this cycle (0 if another instance holds the lock)
     * @throws IllegalStateException if interrupted mid-send; the transaction rolls back
     */
    public int runOnce() {
        int[] published = {0};
        boolean committed = store.inPublisherTransaction(batch -> published[0] = publishBatch(batch));
        if (committed) {
            publishedRows.increment(published[0]);   // counted after commit: a rollback publishes nothing
        }
        return published[0];
    }

    /**
     * Sends settled rows oldest first; stops at budget exhaustion or the first failed send.
     *
     * @return rows acknowledged and marked published in this batch
     */
    private int publishBatch(PendingEventStore.Batch batch) {
        long startNanos = ticker.nanos();   // monotonic: wall-clock jumps cannot stretch the budget
        Instant cutoff = clock.instant().minus(settleDelay);
        int count = 0;
        for (PendingEvent e : batch.next(cutoff, batchSize)) {
            boolean overBudget = ticker.nanos() - startNanos >= cycleBudget.toNanos();
            if (overBudget) {
                log.warn("inbox publish cycle budget exhausted; remaining rows wait for next cycle");
            }
            if (overBudget || !publishRow(e)) {
                break;   // budget hit or send failed; commit rows already acknowledged
            }
            batch.markPublished(e.id(), clock.instant());
            count++;
        }
        return count;
    }

    /**
     * Sends one row under its stored trace context (ADR-25).
     *
     * @return true if acknowledged; false on a send failure (counted and logged)
     * @throws IllegalStateException if interrupted mid-send; the transaction rolls back
     */
    private boolean publishRow(PendingEvent e) {
        try (TraceContextReader.Scope ignored =
                     traceReader.restore(e.traceparent(), e.tracestate(), "rpe.inbox.publish")) {
            publisher.publish(e.accountId(), e.payloadJson(), e.receivedAt());
            return true;
        } catch (InterruptedException | InterruptException ie) {
            Thread.currentThread().interrupt();
            throw new IllegalStateException("interrupted while sending inbox row " + e.id(), ie);   // rollback
        } catch (ExecutionException | TimeoutException | KafkaException
                 | org.springframework.kafka.KafkaException ex) {
            log.warn("publish failed for inbox row {}: {}", e.id(), ex.toString());
            (ex instanceof TimeoutException ? timeoutFailures : kafkaFailures).increment();
            return false;
        }
    }
}
