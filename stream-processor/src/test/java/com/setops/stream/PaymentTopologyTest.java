package com.setops.stream;

import static org.junit.jupiter.api.Assertions.*;

import com.setops.common.Topics;

import java.util.List;
import java.util.Properties;

import org.apache.kafka.common.serialization.StringDeserializer;
import org.apache.kafka.common.serialization.StringSerializer;
import org.apache.kafka.streams.*;
import org.junit.jupiter.api.*;

class PaymentTopologyTest {
    private TopologyTestDriver driver;
    private TestInputTopic<String, String> raw;

    private static String tx(String id, String platform, String amount, String settled, String currency) {
        return "{\"transactionId\":\"%s\",\"platform\":\"%s\",\"amount\":%s,\"settledAmount\":%s,\"currency\":\"%s\",\"cardToken\":\"tok_x\"}"
                .formatted(id, platform, amount, settled, currency);
    }

    @BeforeEach
    void start() {
        var builder = new StreamsBuilder();
        PaymentTopology.build(builder);
        var props = new Properties();
        props.put(StreamsConfig.APPLICATION_ID_CONFIG, "test");
        props.put(StreamsConfig.BOOTSTRAP_SERVERS_CONFIG, "unused:9092");
        driver = new TopologyTestDriver(builder.build(), props);
        raw = driver.createInputTopic(Topics.RAW, new StringSerializer(), new StringSerializer());
    }

    @AfterEach
    void stop() {
        driver.close();
    }

    private List<String> read(String topic) {
        return driver.createOutputTopic(topic, new StringDeserializer(), new StringDeserializer()).readValuesToList();
    }

    private void assertDlq(String input, String reason) {
        raw.pipeInput("k", input);
        var dlq = read(Topics.DLQ);
        assertEquals(1, dlq.size());
        assertTrue(dlq.getFirst().contains(reason));
    }

    @Test
    void t01_validPaymentsAreProcessed() {
        raw.pipeInput("1", tx("TXN1001", "NORTH", "100.00", "100.00", "INR"));
        raw.pipeInput("2", tx("TXN1002", "SOUTH", "250.50", "250.50", "USD"));
        assertEquals(2, read(Topics.PROCESSED).size());
    }

    @Test
    void t02_mismatchGoesToException() {
        raw.pipeInput("3", tx("TXN1003", "MEMPHIS", "75.00", "70.00", "USD"));
        assertTrue(read(Topics.EXCEPTION).getFirst().contains("AMOUNT_MISMATCH"));
    }

    @Test
    void t03_duplicateProducesOneOutput() {
        var value = tx("TXN1001", "NORTH", "100.00", "100.00", "INR");
        raw.pipeInput("1", value);
        raw.pipeInput("1", value);
        assertEquals(1, read(Topics.PROCESSED).size());
    }

    @Test
    void t04_negativeAmount() {
        assertDlq(tx("TXN1004", "NORTH", "-10", "-10", "INR"), "INVALID_AMOUNT");
    }

    @Test
    void t05_unknownPlatform() {
        assertDlq(tx("TXN1005", "EAST", "20", "20", "INR"), "UNKNOWN_PLATFORM");
    }

    @Test
    void t06_invalidCurrency() {
        assertDlq(tx("TXN1006", "SOUTH", "30", "30", "XXX"), "INVALID_CURRENCY");
    }

    @Test
    void t07_brokenJsonDoesNotStopTheApp() {
        assertDlq("{broken", "BAD_JSON");
        raw.pipeInput("1", tx("TXN1001", "NORTH", "100", "100", "INR"));
        assertEquals(1, read(Topics.PROCESSED).size());
    }
}
