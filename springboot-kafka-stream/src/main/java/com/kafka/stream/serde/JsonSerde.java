package com.kafka.stream.serde;

import com.fasterxml.jackson.databind.ObjectMapper;
import org.apache.kafka.common.serialization.Deserializer;
import org.apache.kafka.common.serialization.Serde;
import org.apache.kafka.common.serialization.Serializer;

import java.util.Map;

/**
 * JsonSerde is a custom SerDe (Serializer + Deserializer)
 * used in Kafka Streams to convert Java objects to JSON (byte[])
 * and vice versa.
 *
 * Why needed?
 * Kafka Streams works with byte arrays internally,
 * but we want to work with strongly-typed Java objects.
 */
public class JsonSerde<T> implements Serde<T> {

    // Jackson object mapper for JSON conversion
    private final ObjectMapper objectMapper = new ObjectMapper();

    // Target class type (e.g., TransactionEvent.class)
    private final Class<T> clazz;

    public JsonSerde(Class<T> clazz) {
        this.clazz = clazz;
    }

    /**
     * Serializer: Java Object → byte[]
     * This is used when writing data to Kafka topic
     */
    @Override
    public Serializer<T> serializer() {
        return new Serializer<>() {

            @Override
            public byte[] serialize(String topic, T data) {
                try {
                    if (data == null) {
                        return null;
                    }
                    // Convert Java object to JSON byte array
                    return objectMapper.writeValueAsBytes(data);
                } catch (Exception e) {
                    throw new RuntimeException(
                            "Error serializing JSON message", e
                    );
                }
            }
        };
    }

    /**
     * Deserializer: byte[] → Java Object
     * This is used when reading data from Kafka topic
     */
    @Override
    public Deserializer<T> deserializer() {
        return new Deserializer<>() {

            @Override
            public T deserialize(String topic, byte[] data) {
                try {
                    if (data == null || data.length == 0) {
                        return null;
                    }
                    // Convert JSON byte array back to Java object
                    return objectMapper.readValue(data, clazz);
                } catch (Exception e) {
                    throw new RuntimeException(
                            "Error deserializing JSON message", e
                    );
                }
            }
        };
    }

    /**
     * Configure method (not used here, but required by interface)
     */
    @Override
    public void configure(Map<String, ?> configs, boolean isKey) {
        // No custom configuration needed
    }

    /**
     * Close method (not used here)
     */
    @Override
    public void close() {
        // No resources to close
    }
}