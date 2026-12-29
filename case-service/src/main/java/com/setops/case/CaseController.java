package com.setops.cases;

import java.util.List;
import java.util.LinkedHashMap;
import java.util.Map;

import org.springframework.web.bind.annotation.GetMapping;
import org.springframework.web.bind.annotation.RestController;

@RestController
public class CaseController {
    private final CaseRepository cases;

    public CaseController(CaseRepository cases) {
        this.cases = cases;
    }

    @GetMapping("/api/cases")
    public List<Map<String, Object>> list() {
        return cases.findAllOrdered().stream().map(CaseController::toRow).toList();
    }

    private static Map<String, Object> toRow(CaseEntity paymentCase) {
        var row = new LinkedHashMap<String, Object>();
        row.put("transaction_id", paymentCase.getTransactionId());
        row.put("platform", paymentCase.getPlatform());
        row.put("amount", paymentCase.getAmount());
        row.put("settled_amount", paymentCase.getSettledAmount());
        row.put("currency", paymentCase.getCurrency());
        row.put("reason", paymentCase.getReason());
        return row;
    }
}
