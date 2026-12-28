package com.intech.consumer.model;

import java.math.BigDecimal;

public record Order(String orderId,
                    String customerId,
                    String productName,
                    int quantity,
                    BigDecimal totalPrice) {
}

