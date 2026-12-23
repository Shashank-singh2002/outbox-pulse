package com.outboxpulse.event;

import java.math.BigDecimal;
import java.time.Instant;
import java.util.UUID;

/**
 * Domain event payload serialized into {@code outbox_events} when an order is created.
 */
public record OrderCreatedEvent(
        UUID eventId,
        UUID orderId,
        String customerId,
        String productSku,
        int quantity,
        BigDecimal totalAmount,
        String currency,
        Instant occurredAt) {
}
