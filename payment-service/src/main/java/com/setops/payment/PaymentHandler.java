package com.setops.payment;

import com.setops.common.*;
import org.springframework.kafka.annotation.KafkaListener;
import org.springframework.stereotype.Service;
import org.springframework.transaction.annotation.Transactional;

@Service
public class PaymentHandler {
    private final PaymentRepository payments;
    private final PaymentOutboxRepository outbox;

    public PaymentHandler(PaymentRepository payments, PaymentOutboxRepository outbox) {
        this.payments = payments;
        this.outbox = outbox;
    }

    /**
     * Business row and outbox row commit together, or not at all.
     */
    @Transactional
    @KafkaListener(topics = Topics.PROCESSED)
    public void handle(String message) {
        var event = Json.MAPPER.readValue(message, PaymentEvent.class);
        var tx = event.transaction();
        int inserted = payments.insertIfAbsent(tx.transactionId(), tx.platform(), tx.amount(),
                tx.settledAmount(), tx.currency(), event.reason());
        if (inserted == 0) return; // already handled
        var notification = new NotificationEvent("PAY-" + tx.transactionId(), "PAYMENT_PROCESSED", tx.transactionId());
        outbox.insertNew(notification.eventId(), Json.MAPPER.writeValueAsString(notification));
    }
}
