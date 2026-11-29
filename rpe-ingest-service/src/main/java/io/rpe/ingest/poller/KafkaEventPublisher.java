package io.rpe.ingest.poller;

import org.apache.kafka.clients.producer.ProducerRecord;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.stereotype.Component;

import java.time.Duration;
import java.time.Instant;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;

/**
 * Publishes the stored JSON as-is with an explicit record timestamp, waiting for the broker acknowledgement.
 */
@Component
class KafkaEventPublisher implements EventPublisher {

    private final KafkaTemplate<String, String> kafka;
    private final String topic;
    private final Duration sendTimeout;

    KafkaEventPublisher(KafkaTemplate<String, String> kafka,
                        @Value("${ingest.poller.topic:payment.events}") String topic,
                        @Value("${ingest.poller.send-timeout:5s}") Duration sendTimeout) {
        this.kafka = kafka;
        this.topic = topic;
        this.sendTimeout = sendTimeout;
    }

    @Override
    public void publish(String key, String json, Instant timestamp)
            throws InterruptedException, ExecutionException, TimeoutException {
        Integer anyPartition = null;   // the key picks the partition
        kafka.send(new ProducerRecord<>(topic, anyPartition, timestamp.toEpochMilli(), key, json))
                .get(sendTimeout.toMillis(), TimeUnit.MILLISECONDS);
    }
}
