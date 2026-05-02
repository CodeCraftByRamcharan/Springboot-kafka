package com.kafka.producer.consumer;

import com.kafka.producer.event.UserEvent;
import com.kafka.producer.service.UserEventService;
import org.springframework.kafka.annotation.KafkaListener;
import org.springframework.kafka.support.Acknowledgment;
import org.springframework.stereotype.Component;

@Component
public class UserEventListener {

    private final UserEventService userEventService;

    public UserEventListener(UserEventService userEventService) {
        this.userEventService = userEventService;
    }

    @KafkaListener(
            topics = "${app.kafka.topic}",
            groupId = "user-event-consumer-group"
    )
    public void listen(UserEvent event, Acknowledgment ack) {

        try {
            System.out.println("Consumed: " + event);

            // 1. process + DB insert
            userEventService.process(event);

            // 2. commit only AFTER success
            ack.acknowledge();

            System.out.println("Offset committed");

        } catch (Exception ex) {
            System.err.println("Error processing message: " + ex.getMessage());

            // DO NOT acknowledge → message will be retried
        }
    }
}