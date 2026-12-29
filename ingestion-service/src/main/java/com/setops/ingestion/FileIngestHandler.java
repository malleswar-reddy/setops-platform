package com.setops.ingestion;

import com.setops.common.Json;
import com.setops.common.Transaction;

import java.util.ArrayList;
import java.util.function.BiConsumer;

/**
 * Plain Java, so an AWS Lambda handler can call it later.
 */
public class FileIngestHandler {
    public Result handle(String jsonArray, BiConsumer<String, String> publisher) {
        var root = Json.MAPPER.readTree(jsonArray);
        if (!root.isArray()) throw new IllegalArgumentException("Expected a JSON array");
        var valid = new ArrayList<Transaction>();
        int rejected = 0;
        for (var node : root) {
            try {
                var tx = Json.MAPPER.treeToValue(node, Transaction.class);
                if (tx.transactionId() != null && tx.tokenized()) valid.add(tx);
                else rejected++;
            } catch (RuntimeException e) {
                rejected++; // never log the record: it may hold a card number
            }
        }
        valid.forEach(tx -> publisher.accept(tx.transactionId(), Json.MAPPER.writeValueAsString(tx)));
        return new Result(valid.size(), rejected);
    }

    public record Result(int accepted, int rejected) {
    }
}
