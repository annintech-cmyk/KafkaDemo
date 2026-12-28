package com.intech.consumer.config;

import com.intech.consumer.model.Order;
import org.apache.kafka.clients.admin.NewTopic;
import org.apache.kafka.common.serialization.ByteArraySerializer;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.boot.kafka.autoconfigure.DefaultKafkaProducerFactoryCustomizer;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import org.springframework.kafka.config.TopicBuilder;
import org.springframework.kafka.core.DefaultKafkaProducerFactory;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.kafka.listener.DeadLetterPublishingRecoverer;
import org.springframework.kafka.listener.DefaultErrorHandler;
import org.springframework.kafka.support.serializer.DelegatingByTypeSerializer;
import org.springframework.kafka.support.serializer.JacksonJsonSerializer;
import org.springframework.util.backoff.FixedBackOff;

import java.util.Map;

@Configuration
public class KafkaErrorConfig {

    // If an order fails: wait 1 second, try 2 more times, then move it to orders-dlt
    @Bean
    public DefaultErrorHandler errorHandler(KafkaTemplate<Object, Object> kafkaTemplate) {
        return new DefaultErrorHandler(
                new DeadLetterPublishingRecoverer(kafkaTemplate),
                new FixedBackOff(1000, 2));
    }

    // Same number of partitions as the orders topic
    @Bean
    public NewTopic deadLetterTopic(@Value("${app.kafka.topic}") String topic) {
        return TopicBuilder.name(topic + "-dlt").partitions(3).replicas(1).build();
    }

    // An order is written as JSON. A message that was not valid JSON is copied byte for byte.
    @Bean
    @SuppressWarnings({"unchecked", "rawtypes"})
    public DefaultKafkaProducerFactoryCustomizer deadLetterSerializer() {
        return factory -> ((DefaultKafkaProducerFactory) factory)
                .setValueSerializer(new DelegatingByTypeSerializer(Map.of(
                        Order.class, new JacksonJsonSerializer<Order>(),
                        byte[].class, new ByteArraySerializer())));
    }
}
