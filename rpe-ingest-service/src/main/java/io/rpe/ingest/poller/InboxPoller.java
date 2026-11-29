package io.rpe.ingest.poller;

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

    private volatile boolean running;
    private volatile Thread loopThread;

    public InboxPoller(PendingEventStore store,
                       EventPublisher publisher,
                       Clock clock,
                       MonotonicTicker ticker,
                       @Value("${ingest.poller.interval:500ms}") Duration interval,
                       @Value("${ingest.poller.settle-delay:2s}") Duration settleDelay,
                       @Value("${ingest.poller.batch-size:50}") int batchSize,
                       @Value("${ingest.poller.cycle-budget:10s}") Duration cycleBudget) {
        this.store = store;
        this.publisher = publisher;
        this.clock = clock;
        this.ticker = ticker;
        this.interval = interval;
        this.settleDelay = settleDelay;
        this.batchSize = batchSize;
        this.cycleBudget = cycleBudget;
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
                log.warn("inbox publish cycle failed: {}", e.toString());   // rolled back; rows stay PENDING
            }
            try {
                Thread.sleep(interval.toMillis());   // also exits promptly when interrupted mid-cycle
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
                return;
            }
        }
    }

    /**
     * @return number of rows published and marked in this cycle (0 if another instance holds the lock)
     * @throws IllegalStateException if interrupted mid-send; the transaction rolls back
     */
    public int runOnce() {
        int[] published = {0};
        store.inPublisherTransaction(batch -> {
            long startNanos = ticker.nanos();   // monotonic: wall-clock jumps cannot stretch the budget
            Instant cutoff = clock.instant().minus(settleDelay);
            for (PendingEvent e : batch.next(cutoff, batchSize)) {
                if (ticker.nanos() - startNanos >= cycleBudget.toNanos()) {
                    log.warn("inbox publish cycle budget exhausted; remaining rows wait for next cycle");
                    return;   // commit rows already acknowledged
                }
                try {
                    publisher.publish(e.accountId(), e.payloadJson(), e.receivedAt());
                } catch (InterruptedException | InterruptException ie) {
                    Thread.currentThread().interrupt();
                    throw new IllegalStateException("interrupted while sending inbox row " + e.id(), ie);   // rollback
                } catch (ExecutionException | TimeoutException | KafkaException
                         | org.springframework.kafka.KafkaException ex) {
                    log.warn("publish failed for inbox row {}: {}", e.id(), ex.toString());
                    return;   // commit only rows already acknowledged; nothing after the failed row is sent
                }
                batch.markPublished(e.id(), clock.instant());
                published[0]++;
            }
        });
        return published[0];
    }
}
