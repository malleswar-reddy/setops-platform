package com.setops.payment;

import com.setops.common.OutboxRelay;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.kafka.listener.DefaultErrorHandler;
import org.springframework.util.backoff.FixedBackOff;

@Configuration
class PaymentConfig {
    @Bean
    OutboxRelay outboxRelay(PaymentOutboxStore outboxStore, KafkaTemplate<String, String> kafka) {
        return new OutboxRelay(outboxStore, kafka);
    }

    /**
     * Keep retrying, so an outage never skips a payment.
     */
    @Bean
    DefaultErrorHandler errorHandler() {
        return new DefaultErrorHandler(new FixedBackOff(2000, FixedBackOff.UNLIMITED_ATTEMPTS));
    }
}
