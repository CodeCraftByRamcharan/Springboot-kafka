package com.kafka.producer.controller;

import com.kafka.producer.service.EventService;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.web.bind.annotation.GetMapping;
import org.springframework.web.bind.annotation.RequestMapping;
import org.springframework.web.bind.annotation.RequestParam;
import org.springframework.web.bind.annotation.RestController;

@RestController
@RequestMapping("/api/kafka")
public class KafkaController {

    @Autowired
    private EventService eventService;

    @GetMapping("/publish")
    public String publish(@RequestParam(defaultValue = "10") int count) {

        if (count < 1 || count > 50) {
            return "Count must be between 1 and 50";
        }

        eventService.generateAndPublish(count);

        return count + " messages triggered!";
    }
}