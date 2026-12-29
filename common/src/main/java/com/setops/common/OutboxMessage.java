package com.setops.common;

public record OutboxMessage(String eventId, String payload) {}