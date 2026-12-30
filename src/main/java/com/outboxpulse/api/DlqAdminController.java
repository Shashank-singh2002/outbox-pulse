package com.outboxpulse.api;

import com.outboxpulse.api.dto.DeadLetterEventResponse;
import com.outboxpulse.api.dto.OutboxEventResponse;
import com.outboxpulse.domain.DeadLetterStatus;
import com.outboxpulse.domain.OutboxEventEntity;
import com.outboxpulse.event.OutboxActivityEvent;
import com.outboxpulse.repository.DeadLetterEventRepository;
import com.outboxpulse.repository.OutboxEventRepository;
import java.time.Instant;
import java.util.List;
import java.util.NoSuchElementException;
import java.util.UUID;
import org.springframework.context.ApplicationEventPublisher;
import org.springframework.http.ResponseEntity;
import org.springframework.transaction.annotation.Transactional;
import org.springframework.web.bind.annotation.GetMapping;
import org.springframework.web.bind.annotation.PathVariable;
import org.springframework.web.bind.annotation.PostMapping;
import org.springframework.web.bind.annotation.RequestMapping;
import org.springframework.web.bind.annotation.RestController;

/**
 * Admin endpoints for inspecting and requeuing messages quarantined in the Dead-Letter Queue.
 */
@RestController
@RequestMapping("/api/v1/dlq")
public class DlqAdminController {

    private final DeadLetterEventRepository deadLetterEventRepository;
    private final OutboxEventRepository outboxEventRepository;
    private final ApplicationEventPublisher eventPublisher;

    public DlqAdminController(
            DeadLetterEventRepository deadLetterEventRepository,
            OutboxEventRepository outboxEventRepository,
            ApplicationEventPublisher eventPublisher) {
        this.deadLetterEventRepository = deadLetterEventRepository;
        this.outboxEventRepository = outboxEventRepository;
        this.eventPublisher = eventPublisher;
    }

    @GetMapping
    @Transactional(readOnly = true)
    public ResponseEntity<List<DeadLetterEventResponse>> listDlqEvents() {
        var events = deadLetterEventRepository.findTop50ByOrderByReceivedAtDesc().stream()
                .map(DeadLetterEventResponse::from)
                .toList();
        return ResponseEntity.ok(events);
    }

    /**
     * Requeues a {@code QUARANTINED} DLQ record back into {@code outbox_events} as {@code PENDING}.
     */
    @PostMapping("/{id}/requeue")
    @Transactional
    public ResponseEntity<OutboxEventResponse> requeue(@PathVariable UUID id) {
        var dlqEvent = deadLetterEventRepository.findById(id)
                .orElseThrow(() -> new NoSuchElementException("DLQ event not found: " + id));
        if (dlqEvent.getStatus() != DeadLetterStatus.QUARANTINED) {
            throw new IllegalStateException("DLQ event already requeued: " + id);
        }

        var now = Instant.now();
        dlqEvent.markRequeued(now);

        var replayedOutbox = OutboxEventEntity.pending(
                UUID.randomUUID(),
                "ORDER",
                dlqEvent.getAggregateId() != null ? dlqEvent.getAggregateId() : id.toString(),
                "ORDER_CREATED",
                dlqEvent.getPayload(),
                now);
        outboxEventRepository.save(replayedOutbox);

        eventPublisher.publishEvent(new OutboxActivityEvent(
                now,
                "DLQ_REQUEUED",
                replayedOutbox.getAggregateId(),
                "Requeued DLQ message " + id + " into outbox_events"));

        return ResponseEntity.ok(OutboxEventResponse.from(replayedOutbox));
    }
}
