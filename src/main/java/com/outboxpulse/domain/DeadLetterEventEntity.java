package com.outboxpulse.domain;

import jakarta.persistence.Column;
import jakarta.persistence.Entity;
import jakarta.persistence.EnumType;
import jakarta.persistence.Enumerated;
import jakarta.persistence.Id;
import jakarta.persistence.Table;
import java.time.Instant;
import java.util.UUID;

/**
 * Persistent Dead-Letter Queue (DLQ) record for poison-pill or unrecoverable Kafka messages.
 */
@Entity
@Table(name = "dead_letter_events")
public class DeadLetterEventEntity {

    @Id
    @Column(name = "id", nullable = false, updatable = false)
    private UUID id;

    @Column(name = "original_event_id", length = 100)
    private String originalEventId;

    @Column(name = "topic", nullable = false, length = 128)
    private String topic;

    @Column(name = "aggregate_id", length = 100)
    private String aggregateId;

    @Column(name = "payload", nullable = false, columnDefinition = "TEXT")
    private String payload;

    @Column(name = "error_reason", columnDefinition = "TEXT")
    private String errorReason;

    @Enumerated(EnumType.STRING)
    @Column(name = "status", nullable = false, length = 32)
    private DeadLetterStatus status;

    @Column(name = "received_at", nullable = false, updatable = false)
    private Instant receivedAt;

    @Column(name = "requeued_at")
    private Instant requeuedAt;

    protected DeadLetterEventEntity() {
    }

    public static DeadLetterEventEntity quarantined(
            UUID id,
            String originalEventId,
            String topic,
            String aggregateId,
            String payload,
            String errorReason,
            Instant receivedAt) {
        var entity = new DeadLetterEventEntity();
        entity.id = id;
        entity.originalEventId = originalEventId;
        entity.topic = topic;
        entity.aggregateId = aggregateId;
        entity.payload = payload;
        entity.errorReason = errorReason;
        entity.status = DeadLetterStatus.QUARANTINED;
        entity.receivedAt = receivedAt;
        return entity;
    }

    public void markRequeued(Instant now) {
        this.status = DeadLetterStatus.REQUEUED;
        this.requeuedAt = now;
    }

    public UUID getId() {
        return id;
    }

    public String getOriginalEventId() {
        return originalEventId;
    }

    public String getTopic() {
        return topic;
    }

    public String getAggregateId() {
        return aggregateId;
    }

    public String getPayload() {
        return payload;
    }

    public String getErrorReason() {
        return errorReason;
    }

    public DeadLetterStatus getStatus() {
        return status;
    }

    public Instant getReceivedAt() {
        return receivedAt;
    }

    public Instant getRequeuedAt() {
        return requeuedAt;
    }
}
