package com.intech.producer.controller;

import com.intech.producer.model.Order;
import com.intech.producer.model.OrderReceipt;
import com.intech.producer.service.KafkaOrderProducerService;
import org.springframework.http.HttpStatus;
import org.springframework.http.ProblemDetail;
import org.springframework.http.ResponseEntity;
import org.springframework.kafka.KafkaException;
import org.springframework.web.bind.annotation.ExceptionHandler;
import org.springframework.web.bind.annotation.PostMapping;
import org.springframework.web.bind.annotation.RequestBody;
import org.springframework.web.bind.annotation.RequestMapping;
import org.springframework.web.bind.annotation.RestController;

import java.util.concurrent.CompletionException;

@RestController
@RequestMapping("/kafka")
public class KafkaOrderProducerController {

    private final KafkaOrderProducerService service;

    public KafkaOrderProducerController(KafkaOrderProducerService service) {
        this.service = service;
    }

    // 202 Accepted: the order is safe in Kafka, and the consumer will handle it
    @PostMapping("/add-order")
    public ResponseEntity<OrderReceipt> addOrder(@RequestBody Order order) {
        return ResponseEntity.accepted().body(service.sendOrder(order));
    }

    @ExceptionHandler({KafkaException.class, CompletionException.class})
    public ProblemDetail kafkaIsDown() {
        return ProblemDetail.forStatusAndDetail(HttpStatus.SERVICE_UNAVAILABLE,
                "Kafka did not confirm the order. Is it running?");
    }
}
