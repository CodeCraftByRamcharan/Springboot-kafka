package com.kafka.stream.processor;

import com.kafka.stream.model.TransactionEvent;
import org.apache.kafka.streams.kstream.KStream;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.context.annotation.Bean;
import org.springframework.stereotype.Component;

/**
 * AggregationProcessor
 *
 * Purpose:
 * Performs real-time aggregation of transaction events using Kafka Streams.
 *
 * Business use case:
 * - Track number of transactions per user in real time
 * - Useful for fraud detection, user activity tracking, and analytics
 *
 * Type of processing:
 * - STATEFUL (Kafka maintains internal state store for counts)
 */
@Component
public class AggregationProcessor {

    @Value("${app.kafka.output.user-transaction-count}")
    private String outputTopic;

    /**
     * Aggregation Flow:
     *
     * Base stream (from topic-2 via StreamTopologyConfig)
     *          ↓
     * Group by userId
     *          ↓
     * Count transactions per user
     *          ↓
     * Convert result to stream
     *          ↓
     * Publish to Kafka topic
     *
     * @param stream shared KStream of TransactionEvent (from topic-2)
     */
    @Bean
    public void userTransactionCount(KStream<String, TransactionEvent> stream) {

        stream

                /**
                 * STEP 1: Group events by userId
                 * - Required before performing aggregation
                 * - Defines the key for stateful processing
                 */
                .groupBy((key, value) -> value.userId)

                /**
                 * STEP 2: Count number of events per user
                 * - Kafka Streams maintains an internal state store
                 * - Automatically updates counts on new events
                 */
                .count()

                /**
                 * STEP 3: Convert KTable (stateful result) back to KStream
                 * - Required to publish results to Kafka topic
                 */
                .toStream()

                /**
                 * STEP 4: Log output for debugging and validation
                 * Example:
                 * User Transaction Count -> User: user-1 Count: 5
                 */
                .peek((key, value) ->
                        System.out.println(
                                "User Transaction Count -> User: "
                                        + key
                                        + " Count: "
                                        + value
                        )
                )

                /**
                 * STEP 5: Publish aggregated result to Kafka topic
                 */
                .to(outputTopic);
    }
}