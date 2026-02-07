package com.example.kafka.retry.sample.model;

import java.math.BigDecimal;
import java.time.Instant;

/**
 * Sample order event for demonstrating retry functionality.
 */
public record OrderEvent(
        String orderId,
        String customerId,
        BigDecimal amount,
        String currency,
        OrderStatus status,
        Instant createdAt
) {
    public enum OrderStatus {
        CREATED,
        PAYMENT_PENDING,
        PAYMENT_COMPLETED,
        SHIPPED,
        DELIVERED,
        CANCELLED
    }

    public static OrderEvent sample() {
        return new OrderEvent(
                "order-" + System.currentTimeMillis(),
                "customer-123",
                new BigDecimal("99.99"),
                "USD",
                OrderStatus.CREATED,
                Instant.now()
        );
    }
}
