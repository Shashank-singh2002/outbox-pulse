package com.outboxpulse.api;

import com.outboxpulse.api.dto.OutboxEventResponse;
import com.outboxpulse.api.dto.OutboxStatsResponse;
import com.outboxpulse.domain.DeadLetterStatus;
import com.outboxpulse.domain.OutboxStatus;
import com.outboxpulse.relay.OutboxRelayService;
import com.outboxpulse.repository.DeadLetterEventRepository;
import com.outboxpulse.repository.OrderRepository;
import com.outboxpulse.repository.OutboxEventRepository;
import com.outboxpulse.repository.ProcessedEventRepository;
import java.time.Duration;
import java.time.Instant;
import java.util.List;
import java.util.Map;
import java.util.NoSuchElementException;
import java.util.Optional;
import java.util.UUID;
import org.springframework.http.HttpHeaders;
import org.springframework.http.MediaType;
import org.springframework.http.ResponseEntity;
import org.springframework.transaction.annotation.Transactional;
import org.springframework.web.bind.annotation.GetMapping;
import org.springframework.web.bind.annotation.PathVariable;
import org.springframework.web.bind.annotation.PostMapping;
import org.springframework.web.bind.annotation.RequestMapping;
import org.springframework.web.bind.annotation.RequestParam;
import org.springframework.web.bind.annotation.RestController;

/**
 * Observability and operational admin endpoints for inspecting, pulsing, exporting, and replaying outbox events.
 */
@RestController
@RequestMapping("/api/v1/outbox")
public class OutboxAdminController {

    private final OutboxEventRepository outboxEventRepository;
    private final OrderRepository orderRepository;
    private final ProcessedEventRepository processedEventRepository;
    private final DeadLetterEventRepository deadLetterEventRepository;
    private final Optional<OutboxRelayService> outboxRelayService;

    public OutboxAdminController(
            OutboxEventRepository outboxEventRepository,
            OrderRepository orderRepository,
            ProcessedEventRepository processedEventRepository,
            DeadLetterEventRepository deadLetterEventRepository,
            Optional<OutboxRelayService> outboxRelayService) {
        this.outboxEventRepository = outboxEventRepository;
        this.orderRepository = orderRepository;
        this.processedEventRepository = processedEventRepository;
        this.deadLetterEventRepository = deadLetterEventRepository;
        this.outboxRelayService = outboxRelayService;
    }

    @GetMapping
    @Transactional(readOnly = true)
    public ResponseEntity<List<OutboxEventResponse>> listOutboxEvents(
            @RequestParam(required = false) OutboxStatus status) {
        var events = status == null
                ? outboxEventRepository.findTop50ByOrderByCreatedAtDesc()
                : outboxEventRepository.findTop50ByStatusOrderByCreatedAtDesc(status);
        return ResponseEntity.ok(events.stream().map(OutboxEventResponse::from).toList());
    }

    @GetMapping("/stats")
    @Transactional(readOnly = true)
    public ResponseEntity<OutboxStatsResponse> getStats() {
        double avgLatencyMs = outboxEventRepository.findTop50ByStatusOrderByCreatedAtDesc(OutboxStatus.PUBLISHED)
                .stream()
                .filter(e -> e.getPublishedAt() != null && e.getCreatedAt() != null)
                .mapToLong(e -> Math.max(0L, Duration.between(e.getCreatedAt(), e.getPublishedAt()).toMillis()))
                .average()
                .orElse(0.0);

        return ResponseEntity.ok(new OutboxStatsResponse(
                orderRepository.count(),
                outboxEventRepository.countByStatus(OutboxStatus.PENDING),
                outboxEventRepository.countByStatus(OutboxStatus.PUBLISHED),
                outboxEventRepository.countByStatus(OutboxStatus.FAILED),
                processedEventRepository.count(),
                deadLetterEventRepository.countByStatus(DeadLetterStatus.QUARANTINED),
                Math.round(avgLatencyMs * 100.0) / 100.0));
    }

    @PostMapping("/{id}/retry")
    @Transactional
    public ResponseEntity<OutboxEventResponse> retryFailedEvent(@PathVariable UUID id) {
        var event = outboxEventRepository.findById(id)
                .orElseThrow(() -> new NoSuchElementException("Outbox event not found: " + id));
        if (event.getStatus() != OutboxStatus.FAILED) {
            throw new IllegalStateException("Only FAILED outbox events can be retried; current status: "
                    + event.getStatus());
        }
        event.resetForRetry(Instant.now());
        return ResponseEntity.ok(OutboxEventResponse.from(event));
    }

    @PostMapping("/pulse")
    public ResponseEntity<Map<String, Object>> pulseRelay() {
        if (outboxRelayService.isEmpty()) {
            return ResponseEntity.ok(Map.of(
                    "relayEnabled", false,
                    "relayedCount", 0));
        }
        int relayed = outboxRelayService.get().relayPendingEvents();
        return ResponseEntity.ok(Map.of(
                "relayEnabled", true,
                "relayedCount", relayed));
    }

    @GetMapping("/export")
    @Transactional(readOnly = true)
    public ResponseEntity<List<OutboxEventResponse>> exportAuditLog() {
        var events = outboxEventRepository.findTop50ByOrderByCreatedAtDesc().stream()
                .map(OutboxEventResponse::from)
                .toList();
        return ResponseEntity.ok()
                .header(HttpHeaders.CONTENT_DISPOSITION, "attachment; filename=\"outbox-audit.json\"")
                .contentType(MediaType.APPLICATION_JSON)
                .body(events);
    }
}
