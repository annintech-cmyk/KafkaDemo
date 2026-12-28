package com.intech.consumer.model;

// The order, and the place in Kafka where we read it
public record ReceivedOrder(Order order,
                            int partition,
                            long offset) {
}
