package com.setops.common;

import java.util.concurrent.TimeUnit;

import org.springframework.jdbc.core.simple.JdbcClient;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.scheduling.annotation.Scheduled;

/**
 * Publishes pending outbox rows. A row is marked sent only after Kafka confirms.
 */
public class OutboxRelay {
    private final JdbcClient jdbc;
    private final KafkaTemplate<String, String> kafka;
    private final String table;

    public OutboxRelay(JdbcClient jdbc, KafkaTemplate<String, String> kafka, String schema) {
        this.jdbc = jdbc;
        this.kafka = kafka;
        this.table = schema + ".outbox";
    }

    @Scheduled(fixedDelayString = "${outbox.delay-ms:1000}")
    public void publishPending() {
        var rows = jdbc.sql("select event_id, payload from " + table + " where sent_at is null order by created_at limit 100")
                .query((rs, n) -> new String[]{rs.getString(1), rs.getString(2)}).list();
        for (var row : rows) {
            try {
                kafka.send(Topics.NOTIFICATIONS, row[0], row[1]).get(10, TimeUnit.SECONDS);
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
                return;
            } catch (Exception e) {
                return; // stays pending, retried on the next run
            }
            jdbc.sql("update " + table + " set sent_at = now() where event_id = ?").param(row[0]).update();
        }
    }
}
