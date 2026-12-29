package com.setops.notification;

import com.setops.common.*;

import java.util.List;
import java.util.LinkedHashMap;
import java.util.Map;

import org.slf4j.LoggerFactory;
import org.springframework.kafka.annotation.KafkaListener;
import org.springframework.transaction.annotation.Transactional;
import org.springframework.web.bind.annotation.GetMapping;
import org.springframework.web.bind.annotation.RestController;

@RestController
public class NotificationHandler {
    private final NotificationRepository notifications;

    public NotificationHandler(NotificationRepository notifications) {
        this.notifications = notifications;
    }

    @KafkaListener(topics = Topics.NOTIFICATIONS)
    @Transactional
    public void handle(String message) {
        var e = Json.MAPPER.readValue(message, NotificationEvent.class);
        int inserted = notifications.insertIfAbsent(e.eventId(), e.type(), e.transactionId());
        if (inserted == 1) LoggerFactory.getLogger(getClass()).info("Notify {} {}", e.type(), e.transactionId());
    }

    @GetMapping("/api/notifications")
    public List<Map<String, Object>> list() {
        return notifications.findAllOrdered().stream().map(NotificationHandler::toRow).toList();
    }

    private static Map<String, Object> toRow(NotificationEntity notification) {
        var row = new LinkedHashMap<String, Object>();
        row.put("event_id", notification.getEventId());
        row.put("type", notification.getType());
        row.put("transaction_id", notification.getTransactionId());
        return row;
    }
}
