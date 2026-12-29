package com.setops.payment;

import java.util.List;
import java.util.LinkedHashMap;
import java.util.Map;

import org.springframework.web.bind.annotation.GetMapping;
import org.springframework.web.bind.annotation.RestController;

@RestController
public class PaymentController {
    private final PaymentRepository payments;

    public PaymentController(PaymentRepository payments) {
        this.payments = payments;
    }

    @GetMapping("/api/payments")
    public List<Map<String, Object>> list() {
        return payments.findAllOrdered().stream().map(PaymentController::toRow).toList();
    }

    private static Map<String, Object> toRow(PaymentEntity payment) {
        var row = new LinkedHashMap<String, Object>();
        row.put("transaction_id", payment.getTransactionId());
        row.put("platform", payment.getPlatform());
        row.put("amount", payment.getAmount());
        row.put("settled_amount", payment.getSettledAmount());
        row.put("currency", payment.getCurrency());
        row.put("reason", payment.getReason());
        return row;
    }
}
