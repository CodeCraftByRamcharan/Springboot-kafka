package com.kafka.stream.processor;

import com.kafka.stream.model.TransactionEvent;
import org.apache.kafka.streams.kstream.*;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.context.annotation.Bean;
import org.springframework.stereotype.Component;

import java.time.Duration;

/**
 * WindowingProcessor
 *
 * Purpose:
 * Performs time-based aggregation (windowing) on transaction events.
 *
 * Business use case:
 * - Count number of transactions per user in fixed time intervals
 * - Useful for fraud detection, activity monitoring, rate analysis
 *
 * Type:
 * - STATEFUL Kafka Streams operation
 * - Uses internal state store per user per time window
 *
 * Input:
 * - Shared KStream from StreamTopologyConfig (topic-2)
 *
 * Output:
 * - windowed-transaction-count topic
 */
@Component
public class WindowingProcessor {

    @Value("${app.kafka.output.windowed-transactions}")
    private String outputTopic;

    /**
     * Windowed Aggregation Flow:
     *
     * Base Stream (topic-2)
     *        ↓
     * group by userId
     *        ↓
     * apply 5-minute tumbling window
     *        ↓
     * count events per user per window
     *        ↓
     * publish results to Kafka topic
     *
     * @param stream shared KStream from StreamTopologyConfig
     */
    @Bean
    public void windowedTransactionCount(KStream<String, TransactionEvent> stream) {

        stream

                /**
                 * STEP 1: Group by userId
                 * Required before any aggregation/windowing operation
                 */
                .groupBy((key, value) -> value.userId)

                /**
                 * STEP 2: Apply 5-minute tumbling window
                 *
                 * - Each window is independent (non-overlapping)
                 * - Based on event-time processing
                 */
                .windowedBy(
                        TimeWindows.ofSizeWithNoGrace(Duration.ofMinutes(5))
                )

                /**
                 * STEP 3: Count events per user per window
                 * Kafka Streams maintains internal state store automatically
                 */
                .count()

                /**
                 * STEP 4: Convert KTable → KStream for publishing
                 */
                .toStream()

                /**
                 * STEP 5: Debug logging
                 * WindowedKey contains:
                 * - userId
                 * - time window interval
                 */
                .peek((windowedKey, count) ->
                        System.out.println(
                                "Windowed Count -> User: "
                                        + windowedKey.key()
                                        + " | Count: "
                                        + count
                        )
                )

                /**
                 * STEP 6: Publish result to Kafka topic
                 */
                .to(outputTopic);
    }
}