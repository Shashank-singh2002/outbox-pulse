package com.outboxpulse.api.dto;

import com.outboxpulse.domain.OutboxEventEntity;
import com.outboxpulse.domain.OutboxStatus;
import java.time.Instant;
import java.util.UUID;

/**
 * Public API representation of a transactional outbox event.
 */
public record OutboxEventResponse(
        UUID id,
        String aggregateType,
        String aggregateId,
        String eventType,
        OutboxStatus status,
        int retryCount,
        Instant nextAttemptAt,
        Instant publishedAt,
        String lastError,
        Instant createdAt) {

    public static OutboxEventResponse from(OutboxEventEntity event) {
        return new OutboxEventResponse(
                event.getId(),
                event.getAggregateType(),
                event.getAggregateId(),
                event.getEventType(),
                event.getStatus(),
                event.getRetryCount(),
                event.getNextAttemptAt(),
                event.getPublishedAt(),
                event.getLastError(),
                event.getCreatedAt());
    }
}
