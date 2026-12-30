package com.outboxpulse.api.dto;

import com.outboxpulse.domain.DeadLetterEventEntity;
import com.outboxpulse.domain.DeadLetterStatus;
import java.time.Instant;
import java.util.UUID;

/**
 * Public API representation of a quarantined Dead-Letter Queue message.
 */
public record DeadLetterEventResponse(
        UUID id,
        String originalEventId,
        String topic,
        String aggregateId,
        String payload,
        String errorReason,
        DeadLetterStatus status,
        Instant receivedAt,
        Instant requeuedAt) {

    public static DeadLetterEventResponse from(DeadLetterEventEntity entity) {
        return new DeadLetterEventResponse(
                entity.getId(),
                entity.getOriginalEventId(),
                entity.getTopic(),
                entity.getAggregateId(),
                entity.getPayload(),
                entity.getErrorReason(),
                entity.getStatus(),
                entity.getReceivedAt(),
                entity.getRequeuedAt());
    }
}
