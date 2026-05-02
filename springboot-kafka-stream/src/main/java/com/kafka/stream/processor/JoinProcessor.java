package com.kafka.stream.processor;

import com.kafka.stream.model.AccountEvent;
import com.kafka.stream.model.EnrichedTransaction;
import com.kafka.stream.model.TransactionEvent;
import com.kafka.stream.serde.JsonSerde;
import org.apache.kafka.common.serialization.Serdes;
import org.apache.kafka.streams.StreamsBuilder;
import org.apache.kafka.streams.kstream.*;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.context.annotation.Bean;
import org.springframework.stereotype.Component;

/**
 * JoinProcessor
 *
 * Purpose:
 * Performs stream-table join using shared Kafka Streams topology.
 *
 * Architecture update:
 * - Transaction stream is now provided by StreamTopologyConfig (topic-2)
 * - This processor only enriches data using Account KTable
 */
@Component
public class JoinProcessor {

    @Value("${app.kafka.output.enriched-transactions}")
    private String outputTopic;

    /**
     * Stream-Table Join Flow:
     *
     * Base Stream (topic-2 via StreamTopologyConfig)
     *              ↓
     *   selectKey(userId)
     *              ↓
     *   JOIN with accounts KTable
     *              ↓
     *   Create EnrichedTransaction
     *              ↓
     *   Publish to enriched-transactions topic
     *
     * @param stream shared KStream from StreamTopologyConfig
     * @param builder Kafka Streams topology builder (for KTable)
     */
    @Bean
    public void joinStreams(
            KStream<String, TransactionEvent> stream,
            StreamsBuilder builder
    ) {

        /**
         * STEP 1: Create Account KTable
         * - Represents latest state per user
         * - Continuously updated from "accounts" topic
         */
        KTable<String, AccountEvent> accounts =
                builder.table(
                        "accounts-topic-2",
                        Consumed.with(
                                Serdes.String(),
                                new JsonSerde<>(AccountEvent.class)
                        )
                );

        /**
         * STEP 2: Use shared transaction stream (from topic-2)
         * - No new stream creation here
         * - This ensures single ingestion pipeline
         */
        stream
                /**
                 * STEP 3: Set join key (must match KTable key)
                 */
                .selectKey((key, value) -> value.userId)

                /**
                 * STEP 4: Stream-Table Join
                 * - Transaction enriched with account data
                 */
                .join(
                        accounts,

                        /**
                         * Join logic:
                         * Combine transaction + account into enriched event
                         */
                        (txn, acc) -> {
                            if (acc == null) return null; // optional safety

                            EnrichedTransaction enriched = new EnrichedTransaction();
                            enriched.userId = txn.userId;
                            enriched.amount = txn.amount;
                            enriched.accountType = acc.accountType;
                            return enriched;
                        }
                )

                /**
                 * STEP 5: Debug log
                 */
                .peek((key, value) ->
                        System.out.println("Enriched Transaction: " + value)
                )

                /**
                 * STEP 6: Output topic
                 */
                .to(
                        outputTopic,
                        Produced.with(
                                Serdes.String(),
                                new JsonSerde<>(EnrichedTransaction.class)
                        )
                );
    }
}