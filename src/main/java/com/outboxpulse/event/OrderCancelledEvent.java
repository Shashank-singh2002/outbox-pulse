package com.outboxpulse.event;

import java.time.Instant;
import java.util.UUID;

/**
 * Domain event payload serialized into {@code outbox_events} when an order is cancelled.
 */
public record OrderCancelledEvent(
        UUID eventId,
        UUID orderId,
        String customerId,
        Instant occurredAt) {
}
