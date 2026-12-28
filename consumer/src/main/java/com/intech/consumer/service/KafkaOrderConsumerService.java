package com.intech.consumer.service;

import com.intech.consumer.model.Order;
import com.intech.consumer.model.ReceivedOrder;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.kafka.annotation.KafkaListener;
import org.springframework.stereotype.Service;

import java.util.Collection;
import java.util.Map;
import java.util.concurrent.ConcurrentSkipListMap;

@Service
public class KafkaOrderConsumerService {

    private static final Logger log = LoggerFactory.getLogger(KafkaOrderConsumerService.class);

    // Orders by id. A real app would use a database.
    private final Map<String, ReceivedOrder> orders = new ConcurrentSkipListMap<>();

    @KafkaListener(topics = "${app.kafka.topic}")
    public void consumeOrder(ConsumerRecord<String, Order> message) {
        Order order = message.value();
        log.info("Received {} from {} | partition {} | offset {}",
                order.orderId(), message.key(), message.partition(), message.offset());

        if (order.quantity() < 1) {
            throw new IllegalArgumentException("Quantity must be at least 1");
        }

        // Kafka can deliver a message twice, so we keep only the first one
        orders.putIfAbsent(order.orderId(),
                new ReceivedOrder(order, message.partition(), message.offset()));
    }

    // Reads the failed messages as plain text, because they may not be valid orders
    @KafkaListener(topics = "${app.kafka.topic}-dlt", groupId = "order-service-dlt",
            properties = "value.deserializer=org.apache.kafka.common.serialization.StringDeserializer")
    public void consumeFailedOrder(String message) {
        log.warn("Moved to the dead letter topic: {}", message);
    }

    public Collection<ReceivedOrder> getOrders() {
        return orders.values();
    }
}
