package com.setops.payment;

import static org.junit.jupiter.api.Assertions.*;
import static org.mockito.ArgumentMatchers.anyString;
import static org.mockito.Mockito.*;

import com.setops.common.OutboxRelay;

import java.util.concurrent.CompletableFuture;

import org.junit.jupiter.api.*;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.jdbc.core.simple.JdbcClient;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.test.context.bean.override.mockito.MockitoBean;

/**
 * Needs PostgreSQL: docker compose up -d postgres. Kafka is mocked.
 */
@SpringBootTest(properties = {"spring.kafka.listener.auto-startup=false", "outbox.delay-ms=3600000",
        "spring.datasource.url=${IT_DB_URL:jdbc:postgresql://localhost:5432/setops_test}"})
class PaymentHandlerIT {
    private static final String EVENT = """
            {"transaction":{"transactionId":"IT1","platform":"NORTH","amount":10.00,"settledAmount":10.00,
            "currency":"INR","cardToken":"tok_x"},"reason":null}""";
    @Autowired
    PaymentHandler handler;
    @Autowired
    OutboxRelay relay;
    @Autowired
    JdbcClient jdbc;
    @MockitoBean
    KafkaTemplate<String, String> kafka;

    @BeforeEach
    void clean() {
        jdbc.sql("delete from payment.outbox").update();
        jdbc.sql("delete from payment.payments").update();
    }

    @AfterEach
    void cleanAfterTest() {
        jdbc.sql("delete from payment.outbox").update();
        jdbc.sql("delete from payment.payments").update();
    }

    private long count(String sql) {
        return jdbc.sql(sql).query(Long.class).single();
    }

    @Test
    void t09_sameEventTwiceGivesOneRow() {
        handler.handle(EVENT);
        handler.handle(EVENT);
        assertEquals(1, count("select count(*) from payment.payments"));
        assertEquals(1, count("select count(*) from payment.outbox"));
    }

    @Test
    void t10_outboxFailureRollsBackPayment() {
        jdbc.sql("insert into payment.outbox(event_id, payload) values ('PAY-IT1', 'x')").update();
        assertThrows(RuntimeException.class, () -> handler.handle(EVENT));
        assertEquals(0, count("select count(*) from payment.payments"));
    }

    @Test
    void t11_failedPublishStaysPendingThenRetries() {
        handler.handle(EVENT);
        when(kafka.send(anyString(), anyString(), anyString()))
                .thenReturn(CompletableFuture.failedFuture(new RuntimeException("down")))
                .thenReturn(CompletableFuture.completedFuture(null));
        relay.publishPending();
        assertEquals(1, count("select count(*) from payment.outbox where sent_at is null"));
        relay.publishPending();
        assertEquals(0, count("select count(*) from payment.outbox where sent_at is null"));
    }
}
