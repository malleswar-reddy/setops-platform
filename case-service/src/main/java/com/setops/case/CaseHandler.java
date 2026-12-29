package com.setops.cases;

import com.setops.common.*;
import org.springframework.jdbc.core.simple.JdbcClient;
import org.springframework.kafka.annotation.KafkaListener;
import org.springframework.stereotype.Service;
import org.springframework.transaction.annotation.Transactional;

@Service
public class CaseHandler {
    private final JdbcClient jdbc;

    public CaseHandler(JdbcClient jdbc) {
        this.jdbc = jdbc;
    }

    /**
     * Business row and outbox row commit together, or not at all.
     */
    @Transactional
    @KafkaListener(topics = Topics.EXCEPTION)
    public void handle(String message) {
        var event = Json.MAPPER.readValue(message, PaymentEvent.class);
        var tx = event.transaction();
        int inserted = jdbc.sql("""
                        insert into casesvc.cases(transaction_id, platform, amount, settled_amount, currency, reason)
                        values (?,?,?,?,?,?) on conflict (transaction_id) do nothing""")
                .params(java.util.Arrays.asList(tx.transactionId(), tx.platform(), tx.amount(),
                        tx.settledAmount(), tx.currency(), event.reason()))
                .update();
        if (inserted == 0) return; // already handled
        var notification = new NotificationEvent("CASE-" + tx.transactionId(), "CASE_OPENED", tx.transactionId());
        jdbc.sql("insert into casesvc.outbox(event_id, payload) values (?,?)")
                .params(notification.eventId(), Json.MAPPER.writeValueAsString(notification))
                .update();
    }
}
