package io.rpe.ingest.poller;

import java.time.Instant;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.TimeoutException;

/**
 * Sends one event to the broker and returns only after the broker acknowledged it.
 */
public interface EventPublisher {

    /**
     * @param key       record key (account id)
     * @param json      record value
     * @param timestamp record timestamp, explicitly supplied rather than derived from send time
     * @throws InterruptedException if the waiting thread is interrupted
     * @throws ExecutionException   if the broker send fails
     * @throws TimeoutException     if broker acknowledgement is not received within the timeout
     */
    void publish(String key, String json, Instant timestamp)
            throws InterruptedException, ExecutionException, TimeoutException;
}
