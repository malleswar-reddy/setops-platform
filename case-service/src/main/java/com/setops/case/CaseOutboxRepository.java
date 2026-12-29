package com.setops.cases;

import java.util.List;

import org.springframework.data.domain.Pageable;
import org.springframework.data.jpa.repository.JpaRepository;
import org.springframework.data.jpa.repository.Modifying;
import org.springframework.data.jpa.repository.Query;
import org.springframework.data.repository.query.Param;
import org.springframework.transaction.annotation.Transactional;

public interface CaseOutboxRepository extends JpaRepository<CaseOutboxEntity, String> {
    List<CaseOutboxEntity> findBySentAtIsNullOrderByCreatedAtAsc(Pageable pageable);

    @Modifying
    @Transactional
    @Query(value = "insert into casesvc.outbox(event_id, payload) values (:eventId, :payload)", nativeQuery = true)
    int insertNew(@Param("eventId") String eventId, @Param("payload") String payload);

    @Modifying
    @Query(value = "update casesvc.outbox set sent_at = now() where event_id = :eventId", nativeQuery = true)
    int markSent(@Param("eventId") String eventId);
}