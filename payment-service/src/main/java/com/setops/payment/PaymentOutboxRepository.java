package com.setops.payment;

import java.util.List;

import org.springframework.data.domain.Pageable;
import org.springframework.data.jpa.repository.JpaRepository;
import org.springframework.data.jpa.repository.Modifying;
import org.springframework.data.jpa.repository.Query;
import org.springframework.data.repository.query.Param;
import org.springframework.transaction.annotation.Transactional;

public interface PaymentOutboxRepository extends JpaRepository<PaymentOutboxEntity, String> {
    List<PaymentOutboxEntity> findBySentAtIsNullOrderByCreatedAtAsc(Pageable pageable);

    long countBySentAtIsNull();

    long countByEventIdAndSentAtIsNull(String eventId);

    @Modifying
    @Transactional
    @Query(value = "insert into payment.outbox(event_id, payload) values (:eventId, :payload)", nativeQuery = true)
    int insertNew(@Param("eventId") String eventId, @Param("payload") String payload);

    @Modifying
    @Query(value = "update payment.outbox set sent_at = now() where event_id = :eventId", nativeQuery = true)
    int markSent(@Param("eventId") String eventId);
}