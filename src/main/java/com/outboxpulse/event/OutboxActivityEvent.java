package com.outboxpulse.event;

import java.time.Instant;

/**
 * Lightweight internal activity event broadcast over SSE to live dashboard subscribers.
 */
public record OutboxActivityEvent(
        Instant timestamp,
        String type,
        String aggregateId,
        String message) {
}
