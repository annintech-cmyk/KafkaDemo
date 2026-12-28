package com.intech.producer.service;

import com.intech.producer.model.Order;
import com.intech.producer.model.OrderReceipt;
import org.apache.kafka.clients.producer.RecordMetadata;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.stereotype.Service;

@Service
public class KafkaOrderProducerService {

    private final KafkaTemplate<String, Order> kafkaTemplate;
    private final String topic;

    public KafkaOrderProducerService(KafkaTemplate<String, Order> kafkaTemplate,
                                     @Value("${app.kafka.topic}") String topic) {
        this.kafkaTemplate = kafkaTemplate;
        this.topic = topic;
    }

    public OrderReceipt sendOrder(Order order) {
        // The key is the customer, so one customer's orders stay in one partition, in order
        RecordMetadata saved = kafkaTemplate.send(topic, order.customerId(), order)
                .join()                 // wait until Kafka confirms
                .getRecordMetadata();

        return new OrderReceipt(order.orderId(), saved.topic(), saved.partition(), saved.offset());
    }
}
