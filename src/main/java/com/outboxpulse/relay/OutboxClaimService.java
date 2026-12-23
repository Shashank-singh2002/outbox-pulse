package com.outboxpulse.relay;

import com.outboxpulse.config.OutboxProperties;
import com.outboxpulse.repository.OutboxEventRepository;
import java.time.Instant;
import java.util.List;
import java.util.UUID;
import org.springframework.stereotype.Service;
import org.springframework.transaction.annotation.Transactional;

/**
 * Manages short, isolated database transactions for claiming and updating outbox events
 * so Kafka network I/O never holds a PostgreSQL row lock or connection.
 */
@Service
public class OutboxClaimService {

    private final OutboxEventRepository outboxEventRepository;
    private final OutboxProperties properties;

    public OutboxClaimService(OutboxEventRepository outboxEventRepository, OutboxProperties properties) {
        this.outboxEventRepository = outboxEventRepository;
        this.properties = properties;
    }

    /**
     * Claims up to {@code batchSize} due outbox events using {@code FOR UPDATE SKIP LOCKED}
     * and sets a short-lived lease before releasing the DB transaction.
     */
    @Transactional
    public List<ClaimedOutboxEvent> claimPendingBatch(Instant now) {
        var events = outboxEventRepository.findPendingEventsForRelay(now, properties.batchSize());
        var leaseUntil = now.plusSeconds(properties.claimLeaseSeconds());
        events.forEach(event -> event.claimUntil(leaseUntil));
        return events.stream()
                .map(event -> new ClaimedOutboxEvent(
                        event.getId(),
                        event.getAggregateType(),
                        event.getAggregateId(),
                        event.getEventType(),
                        event.getPayload()))
                .toList();
    }

    @Transactional
    public void markPublished(UUID eventId, Instant publishedAt) {
        outboxEventRepository.findById(eventId)
                .ifPresent(event -> event.markPublished(publishedAt));
    }

    @Transactional
    public void recordFailure(UUID eventId, String errorMessage, Instant now) {
        outboxEventRepository.findById(eventId)
                .ifPresent(event -> event.recordFailure(
                        errorMessage,
                        now,
                        properties.maxRetries(),
                        properties.baseBackoffSeconds()));
    }

    /**
     * Immutable projection of a claimed outbox row used outside the DB transaction.
     */
    public record ClaimedOutboxEvent(
            UUID id,
            String aggregateType,
            String aggregateId,
            String eventType,
            String payload) {
    }
}
