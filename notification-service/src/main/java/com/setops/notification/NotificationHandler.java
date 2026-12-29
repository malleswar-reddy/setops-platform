package com.setops.notification;

import com.setops.common.*;

import java.util.List;
import java.util.Map;

import org.slf4j.LoggerFactory;
import org.springframework.jdbc.core.simple.JdbcClient;
import org.springframework.kafka.annotation.KafkaListener;
import org.springframework.web.bind.annotation.GetMapping;
import org.springframework.web.bind.annotation.RestController;

@RestController
public class NotificationHandler {
    private final JdbcClient jdbc;

    public NotificationHandler(JdbcClient jdbc) {
        this.jdbc = jdbc;
    }

    @KafkaListener(topics = Topics.NOTIFICATIONS)
    public void handle(String message) {
        var e = Json.MAPPER.readValue(message, NotificationEvent.class);
        int inserted = jdbc.sql("insert into notify.notifications(event_id, type, transaction_id) values (?,?,?) on conflict (event_id) do nothing")
                .params(e.eventId(), e.type(), e.transactionId()).update();
        if (inserted == 1) LoggerFactory.getLogger(getClass()).info("Notify {} {}", e.type(), e.transactionId());
    }

    @GetMapping("/api/notifications")
    public List<Map<String, Object>> list() {
        return jdbc.sql("select * from notify.notifications order by event_id").query().listOfRows();
    }
}
