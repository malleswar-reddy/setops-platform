package com.setops.notification;

import java.util.List;

import org.springframework.data.jpa.repository.JpaRepository;
import org.springframework.data.jpa.repository.Modifying;
import org.springframework.data.jpa.repository.Query;
import org.springframework.data.repository.query.Param;

public interface NotificationRepository extends JpaRepository<NotificationEntity, String> {
    @Modifying
    @Query(value = """
            insert into notify.notifications(event_id, type, transaction_id)
            values (:eventId, :type, :transactionId)
            on conflict (event_id) do nothing
            """, nativeQuery = true)
    int insertIfAbsent(@Param("eventId") String eventId, @Param("type") String type,
            @Param("transactionId") String transactionId);

    @Query("select n from NotificationEntity n order by n.eventId")
    List<NotificationEntity> findAllOrdered();
}