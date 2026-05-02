package com.kafka.stream.config;

import com.kafka.stream.model.TransactionEvent;
import com.kafka.stream.serde.JsonSerde;
import org.apache.kafka.common.serialization.Serdes;
import org.apache.kafka.streams.StreamsBuilder;
import org.apache.kafka.streams.kstream.*;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.context.annotation.Bean;
import org.springframework.stereotype.Component;

/**
 * StreamTopologyConfig
 *
 * Purpose:
 * Defines the SINGLE source stream for the entire Kafka Streams application.
 *
 * All processors will reuse this stream instead of creating new ones.
 *
 * This ensures:
 * - Single ingestion point
 * - No duplicate processing
 * - Clean topology design
 */
@Component
public class StreamTopologyConfig {

    @Value("${app.kafka.input-topic}")
    private String inputTopic;

    /**
     * Base Stream:
     * Reads transaction events from Kafka topic.
     *
     * This stream will be injected into all processors.
     */
    @Bean
    public KStream<String, TransactionEvent> baseStream(StreamsBuilder builder) {

        return builder.stream(
                inputTopic,
                Consumed.with(
                        Serdes.String(),
                        new JsonSerde<>(TransactionEvent.class)
                )
        );
    }
}