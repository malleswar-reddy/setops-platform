package com.setops.payment;

import java.util.List;
import java.util.Map;

import org.springframework.jdbc.core.simple.JdbcClient;
import org.springframework.web.bind.annotation.GetMapping;
import org.springframework.web.bind.annotation.RestController;

@RestController
public class PaymentController {
    private final JdbcClient jdbc;

    public PaymentController(JdbcClient jdbc) {
        this.jdbc = jdbc;
    }

    @GetMapping("/api/payments")
    public List<Map<String, Object>> list() {
        return jdbc.sql("select * from payment.payments order by transaction_id").query().listOfRows();
    }
}
