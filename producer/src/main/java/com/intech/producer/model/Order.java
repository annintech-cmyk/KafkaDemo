package com.intech.producer.model;

import java.math.BigDecimal;

public record Order(String orderId,
                    String customerId,
                    String productName,
                    int quantity,
                    BigDecimal totalPrice) {
}

