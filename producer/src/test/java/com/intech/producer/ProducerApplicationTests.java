package com.intech.producer;

import com.intech.producer.model.Order;
import com.intech.producer.model.OrderReceipt;
import com.intech.producer.service.KafkaOrderProducerService;
import org.apache.kafka.clients.consumer.Consumer;
import org.apache.kafka.common.serialization.StringDeserializer;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.kafka.core.DefaultKafkaConsumerFactory;
import org.springframework.kafka.test.EmbeddedKafkaBroker;
import org.springframework.kafka.test.context.EmbeddedKafka;
import org.springframework.kafka.test.utils.KafkaTestUtils;

import java.math.BigDecimal;
import java.util.List;

import static org.assertj.core.api.Assertions.assertThat;

// Starts a small KRaft broker in memory, so the test does not need Docker
@SpringBootTest
@EmbeddedKafka(bootstrapServersProperty = "spring.kafka.bootstrap-servers")
class ProducerApplicationTests {

    @Autowired
    private KafkaOrderProducerService service;

    @Autowired
    private EmbeddedKafkaBroker broker;

    @Test
    void sendsTheOrderAsJsonWithTheCustomerAsKey() {
        OrderReceipt receipt = service.sendOrder(order("order-1", "anna"));

        assertThat(receipt.topic()).isEqualTo("orders");
        assertThat(receipt.offset()).isGreaterThanOrEqualTo(0);

        try (Consumer<String, String> consumer = new DefaultKafkaConsumerFactory<>(
                KafkaTestUtils.consumerProps(broker, "test", false),
                new StringDeserializer(), new StringDeserializer()).createConsumer()) {
            consumer.subscribe(List.of("orders"));
            assertThat(KafkaTestUtils.getRecords(consumer)).anySatisfy(message -> {
                assertThat(message.key()).isEqualTo("anna");
                assertThat(message.value()).contains("\"orderId\":\"order-1\"");
            });
        }
    }

    @Test
    void sameCustomerAlwaysGoesToTheSamePartition() {
        OrderReceipt first = service.sendOrder(order("order-2", "ravi"));
        OrderReceipt second = service.sendOrder(order("order-3", "ravi"));

        assertThat(second.partition()).isEqualTo(first.partition());
        assertThat(second.offset()).isEqualTo(first.offset() + 1);
    }

    private Order order(String orderId, String customerId) {
        return new Order(orderId, customerId, "Keyboard", 1, new BigDecimal("49.90"));
    }
}
