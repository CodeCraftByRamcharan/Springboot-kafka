package com.kafka.stream.model;

import lombok.AllArgsConstructor;
import lombok.Data;
import lombok.NoArgsConstructor;

@Data
@AllArgsConstructor
@NoArgsConstructor
public class TransactionEvent {
    public String transactionId;
    public String userId;
    public double amount;
    public String type;
    public long timestamp;
}