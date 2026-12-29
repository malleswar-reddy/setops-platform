package com.setops.stream;

import org.apache.kafka.streams.StreamsBuilder;
import org.springframework.context.annotation.Configuration;
import org.springframework.beans.factory.annotation.Autowired;

@Configuration
class StreamConfig {
    @Autowired
    void topology(StreamsBuilder builder) {
        PaymentTopology.build(builder);
    }
}
