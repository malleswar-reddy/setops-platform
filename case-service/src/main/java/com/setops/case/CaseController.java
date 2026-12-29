package com.setops.cases;

import java.util.List;
import java.util.Map;

import org.springframework.jdbc.core.simple.JdbcClient;
import org.springframework.web.bind.annotation.GetMapping;
import org.springframework.web.bind.annotation.RestController;

@RestController
public class CaseController {
    private final JdbcClient jdbc;

    public CaseController(JdbcClient jdbc) {
        this.jdbc = jdbc;
    }

    @GetMapping("/api/cases")
    public List<Map<String, Object>> list() {
        return jdbc.sql("select * from casesvc.cases order by transaction_id").query().listOfRows();
    }
}
