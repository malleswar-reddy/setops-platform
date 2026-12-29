package com.setops.payment;

import static org.junit.jupiter.api.Assertions.*;
import static org.mockito.ArgumentMatchers.anyString;
import static org.mockito.Mockito.*;

import com.setops.common.OutboxRelay;

import java.util.concurrent.CompletableFuture;

import org.junit.jupiter.api.*;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.context.SpringBootTest;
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
    PaymentRepository payments;
    @Autowired
    PaymentOutboxRepository outbox;
    @MockitoBean
    KafkaTemplate<String, String> kafka;

    @BeforeEach
    void clean() {
        outbox.deleteAllInBatch();
        payments.deleteAllInBatch();
    }

    @AfterEach
    void cleanAfterTest() {
        outbox.deleteAllInBatch();
        payments.deleteAllInBatch();
    }

    @Test
    void t09_sameEventTwiceGivesOneRow() {
        handler.handle(EVENT);
        handler.handle(EVENT);
        assertEquals(1, payments.count());
        assertEquals(1, outbox.count());
    }

    @Test
    void t10_outboxFailureRollsBackPayment() {
        outbox.insertNew("PAY-IT1", "x");
        assertThrows(RuntimeException.class, () -> handler.handle(EVENT));
        assertEquals(0, payments.count());
    }

    @Test
    void t11_failedPublishStaysPendingThenRetries() {
        handler.handle(EVENT);
        when(kafka.send(anyString(), anyString(), anyString()))
                .thenReturn(CompletableFuture.failedFuture(new RuntimeException("down")))
                .thenReturn(CompletableFuture.completedFuture(null));
        relay.publishPending();
        assertEquals(1, outbox.countBySentAtIsNull());
        relay.publishPending();
        assertEquals(0, outbox.countBySentAtIsNull());
    }
}
