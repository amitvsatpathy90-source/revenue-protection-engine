package io.rpe.ingest.poller;

/**
 * Monotonic time source for elapsed-time budgets; unaffected by wall-clock adjustments.
 */
@FunctionalInterface
public interface MonotonicTicker {

    /**
     * @return nanoseconds from an arbitrary fixed origin; only differences are meaningful
     */
    long nanos();
}
