package com.kafka.producer.controller;

import com.kafka.producer.event.UserEvent;
import com.kafka.producer.repository.UserEventRepository;
import org.springframework.web.bind.annotation.GetMapping;
import org.springframework.web.bind.annotation.RequestMapping;
import org.springframework.web.bind.annotation.RestController;

import java.util.List;

@RestController
@RequestMapping("/debug")
public class DebugController {

    private final UserEventRepository repository;

    public DebugController(UserEventRepository repository) {
        this.repository = repository;
    }

    @GetMapping("/events")
    public List<UserEvent> getAll() {
        return repository.findAll();
    }
}