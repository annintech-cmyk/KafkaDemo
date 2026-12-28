package com.intech.consumer;

import com.intech.consumer.model.ReceivedOrder;
import com.intech.consumer.service.KafkaOrderConsumerService;
import org.apache.kafka.clients.consumer.Consumer;
import org.apache.kafka.common.serialization.StringDeserializer;
import org.apache.kafka.common.serialization.StringSerializer;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.kafka.core.DefaultKafkaConsumerFactory;
import org.springframework.kafka.core.DefaultKafkaProducerFactory;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.kafka.test.EmbeddedKafkaBroker;
import org.springframework.kafka.test.context.EmbeddedKafka;
import org.springframework.kafka.test.utils.KafkaTestUtils;

import java.time.Duration;
import java.util.ArrayList;
import java.util.List;

import static org.assertj.core.api.Assertions.assertThat;
import static org.awaitility.Awaitility.await;

// Starts a small KRaft broker in memory, so the test does not need Docker
@SpringBootTest
@EmbeddedKafka(partitions = 3, topics = {"orders", "orders-dlt"},
        bootstrapServersProperty = "spring.kafka.bootstrap-servers")
class ConsumerApplicationTests {

    @Autowired
    private KafkaOrderConsumerService service;

    @Autowired
    private EmbeddedKafkaBroker broker;

    @Test
    void keepsGoodOrdersOnceAndMovesBadOnesToTheDeadLetterTopic() {
        var producer = new DefaultKafkaProducerFactory<>(KafkaTestUtils.producerProps(broker),
                new StringSerializer(), new StringSerializer());
        var kafka = new KafkaTemplate<>(producer);

        // Same key, so all five messages go to one partition and are read in this order
        kafka.send("orders", "anna", json("order-1", 2)).join();
        kafka.send("orders", "anna", json("order-1", 2)).join();   // sent twice
        kafka.send("orders", "anna", json("order-2", 0)).join();   // bad quantity
        kafka.send("orders", "anna", "this is not json").join();
        kafka.send("orders", "anna", json("order-3", 1)).join();

        // order-3 arrives, so the bad messages did not block the good ones
        await().atMost(Duration.ofSeconds(30)).untilAsserted(() ->
                assertThat(service.getOrders()).extracting(ReceivedOrder::order)
                        .extracting("orderId").containsExactly("order-1", "order-3"));

        assertThat(readDeadLetters(2)).containsExactly(json("order-2", 0), "this is not json");
        producer.destroy();
    }

    private List<String> readDeadLetters(int count) {
        List<String> values = new ArrayList<>();
        try (Consumer<String, String> consumer = new DefaultKafkaConsumerFactory<>(
                KafkaTestUtils.consumerProps(broker, "test", false),
                new StringDeserializer(), new StringDeserializer()).createConsumer()) {
            broker.consumeFromAnEmbeddedTopic(consumer, "orders-dlt");
            KafkaTestUtils.getRecords(consumer, Duration.ofSeconds(10), count)
                    .forEach(message -> values.add(message.value()));
        }
        return values;
    }

    private String json(String orderId, int quantity) {
        return """
                {"orderId":"%s","customerId":"anna","productName":"Keyboard","quantity":%d,"totalPrice":49.90}"""
                .formatted(orderId, quantity);
    }
}
