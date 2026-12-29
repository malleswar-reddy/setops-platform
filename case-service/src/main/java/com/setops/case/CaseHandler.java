package com.setops.cases;

import com.setops.common.*;
import org.springframework.kafka.annotation.KafkaListener;
import org.springframework.stereotype.Service;
import org.springframework.transaction.annotation.Transactional;

@Service
public class CaseHandler {
    private final CaseRepository cases;
    private final CaseOutboxRepository outbox;

    public CaseHandler(CaseRepository cases, CaseOutboxRepository outbox) {
        this.cases = cases;
        this.outbox = outbox;
    }

    /**
     * Business row and outbox row commit together, or not at all.
     */
    @Transactional
    @KafkaListener(topics = Topics.EXCEPTION)
    public void handle(String message) {
        var event = Json.MAPPER.readValue(message, PaymentEvent.class);
        var tx = event.transaction();
        int inserted = cases.insertIfAbsent(tx.transactionId(), tx.platform(), tx.amount(),
                tx.settledAmount(), tx.currency(), event.reason());
        if (inserted == 0) return; // already handled
        var notification = new NotificationEvent("CASE-" + tx.transactionId(), "CASE_OPENED", tx.transactionId());
        outbox.insertNew(notification.eventId(), Json.MAPPER.writeValueAsString(notification));
    }
}
