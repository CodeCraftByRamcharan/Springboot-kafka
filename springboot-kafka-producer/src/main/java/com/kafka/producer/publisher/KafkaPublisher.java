package com.kafka.producer.publisher;

import com.kafka.producer.event.UserEvent;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.stereotype.Component;

@Component
public class KafkaPublisher {

    @Autowired
    private KafkaTemplate<String, UserEvent> kafkaTemplate;

    @Value("${app.kafka.topic}")
    private String topic;

    public void publish(String key, UserEvent event) {
        kafkaTemplate.send(topic, key, event)
                .whenComplete((result, ex) -> {
                    if (ex == null) {
                        System.out.println("Published to partition: " +
                                result.getRecordMetadata().partition());
                    } else {
                        System.err.println("Failed: " + ex.getMessage());
                    }
                });
    }
}