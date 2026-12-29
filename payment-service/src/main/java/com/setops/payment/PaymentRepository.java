package com.setops.payment;

import java.math.BigDecimal;
import java.util.List;

import org.springframework.data.jpa.repository.JpaRepository;
import org.springframework.data.jpa.repository.Modifying;
import org.springframework.data.jpa.repository.Query;
import org.springframework.data.repository.query.Param;

public interface PaymentRepository extends JpaRepository<PaymentEntity, String> {
    @Modifying
    @Query(value = """
            insert into payment.payments(transaction_id, platform, amount, settled_amount, currency, reason)
            values (:transactionId, :platform, :amount, :settledAmount, :currency, :reason)
            on conflict (transaction_id) do nothing
            """, nativeQuery = true)
    int insertIfAbsent(@Param("transactionId") String transactionId, @Param("platform") String platform,
            @Param("amount") BigDecimal amount, @Param("settledAmount") BigDecimal settledAmount,
            @Param("currency") String currency, @Param("reason") String reason);

    @Query("select p from PaymentEntity p order by p.transactionId")
    List<PaymentEntity> findAllOrdered();
}