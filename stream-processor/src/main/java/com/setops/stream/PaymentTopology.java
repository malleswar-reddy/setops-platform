package com.setops.stream;

import com.setops.common.*;

import java.math.BigDecimal;
import java.time.Duration;
import java.util.Set;

import org.apache.kafka.common.serialization.Serdes;
import org.apache.kafka.streams.KeyValue;
import org.apache.kafka.streams.StreamsBuilder;
import org.apache.kafka.streams.kstream.Consumed;
import org.apache.kafka.streams.kstream.Produced;
import org.apache.kafka.streams.processor.PunctuationType;
import org.apache.kafka.streams.processor.api.Processor;
import org.apache.kafka.streams.processor.api.ProcessorContext;
import org.apache.kafka.streams.processor.api.Record;
import org.apache.kafka.streams.state.KeyValueStore;
import org.apache.kafka.streams.state.Stores;

public final class PaymentTopology {
    static final String STORE = "seen-transactions";
    private static final long RETENTION_MS = Duration.ofHours(24).toMillis();
    private static final Set<String> PLATFORMS = Set.of("NORTH", "SOUTH", "MEMPHIS");
    private static final Set<String> CURRENCIES = Set.of("INR", "USD");

    public static void build(StreamsBuilder builder) {
        builder.addStateStore(Stores.keyValueStoreBuilder(
                Stores.persistentKeyValueStore(STORE), Serdes.String(), Serdes.Long()));
        var text = Consumed.with(Serdes.String(), Serdes.String());
        var out = Produced.with(Serdes.String(), Serdes.String());
        var routed = builder.stream(Topics.RAW, text).process(Router::new, STORE);
        for (var topic : new String[]{Topics.PROCESSED, Topics.EXCEPTION, Topics.DLQ}) {
            routed.filter((k, r) -> r.topic().equals(topic)).mapValues(Routed::value).to(topic, out);
        }
    }

    record Routed(String topic, String value) {
    }

    static class Router implements Processor<String, String, String, Routed> {
        private ProcessorContext<String, Routed> context;
        private KeyValueStore<String, Long> seen;

        private static String validate(Transaction tx) {
            if (!tx.tokenized()) return "INVALID_TOKEN";
            if (tx.amount() == null || tx.settledAmount() == null || tx.amount().compareTo(BigDecimal.ZERO) <= 0)
                return "INVALID_AMOUNT";
            if (tx.platform() == null || !PLATFORMS.contains(tx.platform())) return "UNKNOWN_PLATFORM";
            if (tx.currency() == null || !CURRENCIES.contains(tx.currency())) return "INVALID_CURRENCY";
            return null;
        }

        @Override
        public void init(ProcessorContext<String, Routed> context) {
            this.context = context;
            this.seen = context.getStateStore(STORE);
            context.schedule(Duration.ofHours(1), PunctuationType.WALL_CLOCK_TIME, now -> {
                try (var all = seen.all()) {
                    while (all.hasNext()) {
                        KeyValue<String, Long> e = all.next();
                        if (now - e.value > RETENTION_MS) seen.delete(e.key);
                    }
                }
            });
        }

        @Override
        public void process(Record<String, String> record) {
            Transaction tx;
            try {
                tx = Json.MAPPER.readValue(record.value(), Transaction.class);
                if (tx.transactionId() == null) throw new IllegalArgumentException();
            } catch (RuntimeException e) {
                // the unreadable text is not copied: it could hold a card number
                forward(record, Topics.DLQ, "{\"reason\":\"BAD_JSON\"}");
                return;
            }
            long now = context.currentSystemTimeMs();
            Long first = seen.get(tx.transactionId());
            if (first != null && now - first <= RETENTION_MS) return;
            seen.put(tx.transactionId(), now);

            String error = validate(tx);
            if (error != null) {
                var safe = tx.tokenized() ? tx : new Transaction(tx.transactionId(), tx.platform(),
                        tx.amount(), tx.settledAmount(), tx.currency(), null);
                send(record, Topics.DLQ, safe, error);
            } else if (tx.amount().compareTo(tx.settledAmount()) != 0) {
                send(record, Topics.EXCEPTION, tx, "AMOUNT_MISMATCH");
            } else {
                send(record, Topics.PROCESSED, tx, null);
            }
        }

        private void send(Record<String, String> record, String topic, Transaction tx, String reason) {
            forward(record, topic, Json.MAPPER.writeValueAsString(new PaymentEvent(tx, reason)));
        }

        private void forward(Record<String, String> record, String topic, String value) {
            context.forward(record.withValue(new Routed(topic, value)));
        }
    }
}
