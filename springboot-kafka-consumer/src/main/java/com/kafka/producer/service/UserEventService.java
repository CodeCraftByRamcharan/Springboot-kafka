package com.kafka.producer.service;

import com.kafka.producer.event.UserEvent;
import com.kafka.producer.repository.UserEventRepository;
import org.springframework.stereotype.Service;

@Service
public class UserEventService {

    private final UserEventRepository repository;

    public UserEventService(UserEventRepository repository) {
        this.repository = repository;
    }

    public void process(UserEvent event) {

        UserEvent entity = new UserEvent(
                null,
                event.getUserId(),
                event.getAction(),
                event.getTimestamp()
        );

        repository.save(entity);

        System.out.println("Saved to DB: " + entity.getUserId());
    }
}