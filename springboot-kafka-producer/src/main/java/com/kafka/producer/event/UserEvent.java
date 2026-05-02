package com.kafka.producer.event;

import lombok.Getter;
import lombok.Setter;

@Getter
@Setter
public class UserEvent {
    private String userId;
    private String action;
    private long timestamp;

    // constructors
    public UserEvent() {}

    public UserEvent(String userId, String action, long timestamp) {
        this.userId = userId;
        this.action = action;
        this.timestamp = timestamp;
    }
}