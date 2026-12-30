package com.outboxpulse.api.dto;

import com.outboxpulse.domain.ProcessedEventEntity;
import java.time.Instant;
import java.util.List;
import java.util.UUID;

/**
 * Unified audit timeline combining order state, outbox events, and idempotent consumer records.
 */
public record OrderTimelineResponse(
        OrderResponse order,
        List<OutboxEventResponse> outboxEvents,
        List<ProcessedEventSummary> processedEvents) {

    public record ProcessedEventSummary(
            UUID eventId,
            String eventType,
            Instant processedAt) {

        public static ProcessedEventSummary from(ProcessedEventEntity entity) {
            return new ProcessedEventSummary(
                    entity.getEventId(),
                    entity.getEventType(),
                    entity.getProcessedAt());
        }
    }
}
