package com.kafka.stream.processor;

import com.kafka.stream.model.TransactionEvent;
import com.kafka.stream.serde.JsonSerde;
import org.apache.kafka.common.serialization.Serdes;
import org.apache.kafka.streams.kstream.*;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.context.annotation.Bean;
import org.springframework.stereotype.Component;

/**
 * TransactionStreamProcessor
 *
 * Purpose:
 * Applies stateless business logic on shared transaction stream:
 *
 * - Logs incoming events
 * - Filters high-value transactions (> 1000)
 * - Publishes filtered output to Kafka topic
 *
 * This processor does NOT create its own Kafka stream.
 */
@Component
public class TransactionStreamProcessor {

    @Value("${app.kafka.output.high-value-transactions}")
    private String highValueTopic;

    /**
     * Stateless processing pipeline
     *
     * Input: shared KStream from StreamTopologyConfig
     * Output: filtered Kafka topic
     */
    @Bean
    public void processTransactions(
            KStream<String, TransactionEvent> stream
    ) {

        stream

                /**
                 * STEP 1: Log incoming events for debugging
                 */
                .peek((key, value) ->
                        System.out.println("Received Transaction: " + value)
                )

                /**
                 * STEP 2: Business rule filter
                 * Only allow high-value transactions
                 */
                .filter((key, value) ->
                        value != null && value.amount > 1000
                )

                /**
                 * STEP 3: Publish filtered results
                 */
                .to(
                        highValueTopic,
                        Produced.with(
                                Serdes.String(),
                                new JsonSerde<>(TransactionEvent.class)
                        )
                );
    }
}