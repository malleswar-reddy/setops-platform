package com.setops.notification;

import jakarta.persistence.Column;
import jakarta.persistence.Entity;
import jakarta.persistence.Id;
import jakarta.persistence.Table;

@Entity
@Table(schema = "notify", name = "notifications")
public class NotificationEntity {
    @Id
    @Column(name = "event_id", length = 80, nullable = false)
    private String eventId;

    @Column(length = 40, nullable = false)
    private String type;

    @Column(name = "transaction_id", length = 64, nullable = false)
    private String transactionId;

    protected NotificationEntity() {}

    public NotificationEntity(String eventId, String type, String transactionId) {
        this.eventId = eventId;
        this.type = type;
        this.transactionId = transactionId;
    }

    public String getEventId() { return eventId; }
    public String getType() { return type; }
    public String getTransactionId() { return transactionId; }
}