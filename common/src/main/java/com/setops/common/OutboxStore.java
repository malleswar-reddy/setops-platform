package com.setops.common;

import java.util.List;

public interface OutboxStore {
    List<OutboxMessage> findPending(int limit);

    void markSent(String eventId);
}