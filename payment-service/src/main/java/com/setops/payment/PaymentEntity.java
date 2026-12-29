package com.setops.payment;

import java.math.BigDecimal;

import jakarta.persistence.Column;
import jakarta.persistence.Entity;
import jakarta.persistence.Id;
import jakarta.persistence.Table;
import org.hibernate.annotations.JdbcTypeCode;
import org.hibernate.type.SqlTypes;

@Entity
@Table(schema = "payment", name = "payments")
public class PaymentEntity {
    @Id
    @Column(name = "transaction_id", length = 64, nullable = false)
    private String transactionId;

    @Column(length = 16, nullable = false)
    private String platform;

    @Column(precision = 19, scale = 2, nullable = false)
    private BigDecimal amount;

    @Column(name = "settled_amount", precision = 19, scale = 2, nullable = false)
    private BigDecimal settledAmount;

    @JdbcTypeCode(SqlTypes.CHAR)
    @Column(length = 3, nullable = false)
    private String currency;

    @Column(length = 40)
    private String reason;

    protected PaymentEntity() {}

    public PaymentEntity(String transactionId, String platform, BigDecimal amount, BigDecimal settledAmount,
            String currency, String reason) {
        this.transactionId = transactionId;
        this.platform = platform;
        this.amount = amount;
        this.settledAmount = settledAmount;
        this.currency = currency;
        this.reason = reason;
    }

    public String getTransactionId() { return transactionId; }
    public String getPlatform() { return platform; }
    public BigDecimal getAmount() { return amount; }
    public BigDecimal getSettledAmount() { return settledAmount; }
    public String getCurrency() { return currency; }
    public String getReason() { return reason; }
}