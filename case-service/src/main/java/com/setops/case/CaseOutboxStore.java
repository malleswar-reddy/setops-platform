package com.setops.cases;

import java.util.List;

import com.setops.common.OutboxMessage;
import com.setops.common.OutboxStore;
import org.springframework.data.domain.PageRequest;
import org.springframework.stereotype.Repository;
import org.springframework.transaction.annotation.Transactional;

@Repository
class CaseOutboxStore implements OutboxStore {
    private final CaseOutboxRepository repository;

    CaseOutboxStore(CaseOutboxRepository repository) {
        this.repository = repository;
    }

    @Override
    @Transactional(readOnly = true)
    public List<OutboxMessage> findPending(int limit) {
        return repository.findBySentAtIsNullOrderByCreatedAtAsc(PageRequest.of(0, limit)).stream()
                .map(row -> new OutboxMessage(row.getEventId(), row.getPayload()))
                .toList();
    }

    @Override
    @Transactional
    public void markSent(String eventId) {
        repository.markSent(eventId);
    }
}
