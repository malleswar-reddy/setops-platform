package com.setops.common;

public record PaymentEvent(Transaction transaction, String reason) {
}
