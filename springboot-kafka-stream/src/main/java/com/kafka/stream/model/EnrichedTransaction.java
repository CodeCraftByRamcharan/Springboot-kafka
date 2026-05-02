package com.kafka.stream.model;

import lombok.AllArgsConstructor;
import lombok.Data;
import lombok.NoArgsConstructor;

@Data
@AllArgsConstructor
@NoArgsConstructor
public class EnrichedTransaction {
    public String userId;
    public double amount;
    public String accountType;
}
