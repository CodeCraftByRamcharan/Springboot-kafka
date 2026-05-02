package com.kafka.producer.service;

import com.kafka.producer.event.UserEvent;
import com.kafka.producer.publisher.KafkaPublisher;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.stereotype.Service;

import java.util.Random;

@Service
public class EventService {

    @Autowired
    private KafkaPublisher kafkaPublisher;

    public void generateAndPublish(int count) {

        for (int i = 0; i < count; i++) {

            UserEvent event = new UserEvent(
                    "user-" + i,
                    getRandomAction(),
                    System.currentTimeMillis()
            );

            kafkaPublisher.publish(event.getUserId(), event);
        }
    }

    private String getRandomAction() {
        String[] actions = {"LOGIN", "LOGOUT", "PURCHASE", "VIEW"};
        return actions[new Random().nextInt(actions.length)];
    }
}