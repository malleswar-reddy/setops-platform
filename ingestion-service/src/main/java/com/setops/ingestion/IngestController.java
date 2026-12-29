package com.setops.ingestion;

import com.setops.common.Topics;

import java.util.concurrent.TimeUnit;

import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.web.bind.annotation.PostMapping;
import org.springframework.web.bind.annotation.RequestBody;
import org.springframework.web.bind.annotation.RestController;

@RestController
public class IngestController {
    private final KafkaTemplate<String, String> kafka;
    private final FileIngestHandler handler = new FileIngestHandler();

    public IngestController(KafkaTemplate<String, String> kafka) {
        this.kafka = kafka;
    }

    @PostMapping(value = "/api/ingest", consumes = "application/json")
    public FileIngestHandler.Result ingest(@RequestBody byte[] body) {
        return handler.handle(new String(body, java.nio.charset.StandardCharsets.UTF_8), (key, value) -> {
            try {
                kafka.send(Topics.RAW, key, value).get(10, TimeUnit.SECONDS);
            } catch (Exception e) {
                throw new IllegalStateException("Kafka publish failed", e);
            }
        });
    }
}
