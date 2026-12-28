package com.intech.producer.model;

// Tells the caller where Kafka stored the order
public record OrderReceipt(String orderId,
                           String topic,
                           int partition,
                           long offset) {
}
