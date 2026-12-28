package com.outboxpulse.api.dto;

import com.outboxpulse.domain.OrderEntity;
import com.outboxpulse.domain.OrderStatus;
import java.math.BigDecimal;
import java.time.Instant;
import java.util.UUID;

/**
 * Public API representation of a persisted order.
 */
public record OrderResponse(
        UUID id,
        String customerId,
        String productSku,
        int quantity,
        BigDecimal totalAmount,
        String currency,
        OrderStatus status,
        Instant createdAt,
        Instant updatedAt) {

    public static OrderResponse from(OrderEntity order) {
        return new OrderResponse(
                order.getId(),
                order.getCustomerId(),
                order.getProductSku(),
                order.getQuantity(),
                order.getTotalAmount(),
                order.getCurrency(),
                order.getStatus(),
                order.getCreatedAt(),
                order.getUpdatedAt());
    }
}
