package io.rpe.ingest.poller;

import java.time.Instant;
import java.util.List;
import java.util.function.Consumer;

/**
 * Storage side of the poller: one transaction under a cluster-wide lock, so only one instance publishes.
 */
public interface PendingEventStore {

    /**
     * Runs {@code work} in a single transaction that holds the publisher lock.
     *
     * @return false if another instance holds the lock (work not run); true once work committed
     */
    boolean inPublisherTransaction(Consumer<Batch> work);

    /**
     * Read-only backlog snapshot taken outside the publisher lock, so every instance can report it.
     */
    PendingStats pendingStats();

    /**
     * @param count            number of PENDING rows
     * @param oldestReceivedAt {@code received_at} of the oldest PENDING row; null when none are pending
     */
    record PendingStats(long count, Instant oldestReceivedAt) {
    }

    /**
     * Operations valid only inside {@link #inPublisherTransaction}.
     */
    interface Batch {

        /**
         * @return up to {@code limit} PENDING rows with {@code received_at <= cutoff}, oldest first
         */
        List<PendingEvent> next(Instant cutoff, int limit);

        void markPublished(long id, Instant publishedAt);
    }
}
