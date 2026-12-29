package com.setops.common;

import java.math.BigDecimal;

public record Transaction(String transactionId, String platform, BigDecimal amount,
                          BigDecimal settledAmount, String currency, String cardToken) {
    /**
     * Only tokenized cards may enter Kafka.
     */
    public boolean tokenized() {
        return cardToken != null && cardToken.startsWith("tok_");
    }
}
