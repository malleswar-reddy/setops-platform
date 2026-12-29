package com.setops.common;

import java.util.concurrent.TimeUnit;

import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.scheduling.annotation.Scheduled;

/**
 * Publishes pending outbox rows. A row is marked sent only after Kafka confirms.
 */
public class OutboxRelay {
    private final OutboxStore outboxStore;
    private final KafkaTemplate<String, String> kafka;

    public OutboxRelay(OutboxStore outboxStore, KafkaTemplate<String, String> kafka) {
        this.outboxStore = outboxStore;
        this.kafka = kafka;
    }

    @Scheduled(fixedDelayString = "${outbox.delay-ms:1000}")
    public void publishPending() {
        var rows = outboxStore.findPending(100);
        for (var row : rows) {
            try {
                kafka.send(Topics.NOTIFICATIONS, row.eventId(), row.payload()).get(10, TimeUnit.SECONDS);
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
                return;
            } catch (Exception e) {
                return; // stays pending, retried on the next run
            }
            outboxStore.markSent(row.eventId());
        }
    }
}
