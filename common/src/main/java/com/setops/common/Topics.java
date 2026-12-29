package com.setops.common;

public final class Topics {
    public static final String RAW = "payments.raw";
    public static final String PROCESSED = "payments.processed";
    public static final String EXCEPTION = "payments.exception";
    public static final String DLQ = "payments.dlq";
    public static final String NOTIFICATIONS = "notification.events";

    private Topics() {
    }
}
