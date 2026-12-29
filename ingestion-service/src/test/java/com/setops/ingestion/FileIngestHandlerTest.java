package com.setops.ingestion;

import static org.junit.jupiter.api.Assertions.*;

import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayList;

import org.junit.jupiter.api.Test;

class FileIngestHandlerTest {
    @Test
    void t08_rawCardNumberIsRejectedAndNeverPublished() throws Exception {
        var published = new ArrayList<String>();
        var result = new FileIngestHandler().handle(
                Files.readString(Path.of("../sample-data/transactions.json")), (k, v) -> published.add(v));
        assertEquals(7, result.accepted());
        assertEquals(1, result.rejected());
        assertTrue(published.stream().noneMatch(v -> v.contains("4111111111111111")));
    }
}
