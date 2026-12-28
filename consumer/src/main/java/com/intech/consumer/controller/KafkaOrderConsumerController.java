package com.intech.consumer.controller;

import com.intech.consumer.model.ReceivedOrder;
import com.intech.consumer.service.KafkaOrderConsumerService;
import org.springframework.web.bind.annotation.GetMapping;
import org.springframework.web.bind.annotation.RequestMapping;
import org.springframework.web.bind.annotation.RestController;

import java.util.Collection;

@RestController
@RequestMapping("/kafka")
public class KafkaOrderConsumerController {

    private final KafkaOrderConsumerService service;

    public KafkaOrderConsumerController(KafkaOrderConsumerService service) {
        this.service = service;
    }

    @GetMapping("/get-orders")
    public Collection<ReceivedOrder> getOrders() {
        return service.getOrders();
    }
}
