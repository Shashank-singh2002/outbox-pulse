package com.outboxpulse.api;

import com.outboxpulse.api.dto.OutboxEventResponse;
import com.outboxpulse.api.dto.OutboxStatsResponse;
import com.outboxpulse.domain.OutboxStatus;
import com.outboxpulse.repository.OrderRepository;
import com.outboxpulse.repository.OutboxEventRepository;
import com.outboxpulse.repository.ProcessedEventRepository;
import java.time.Instant;
import java.util.List;
import java.util.NoSuchElementException;
import java.util.UUID;
import org.springframework.http.ResponseEntity;
import org.springframework.transaction.annotation.Transactional;
import org.springframework.web.bind.annotation.GetMapping;
import org.springframework.web.bind.annotation.PathVariable;
import org.springframework.web.bind.annotation.PostMapping;
import org.springframework.web.bind.annotation.RequestMapping;
import org.springframework.web.bind.annotation.RequestParam;
import org.springframework.web.bind.annotation.RestController;

/**
 * Observability and operational admin endpoints for inspecting and replaying outbox events.
 */
@RestController
@RequestMapping("/api/v1/outbox")
public class OutboxAdminController {

    private final OutboxEventRepository outboxEventRepository;
    private final OrderRepository orderRepository;
    private final ProcessedEventRepository processedEventRepository;

    public OutboxAdminController(
            OutboxEventRepository outboxEventRepository,
            OrderRepository orderRepository,
            ProcessedEventRepository processedEventRepository) {
        this.outboxEventRepository = outboxEventRepository;
        this.orderRepository = orderRepository;
        this.processedEventRepository = processedEventRepository;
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
        return ResponseEntity.ok(new OutboxStatsResponse(
                orderRepository.count(),
                outboxEventRepository.countByStatus(OutboxStatus.PENDING),
                outboxEventRepository.countByStatus(OutboxStatus.PUBLISHED),
                outboxEventRepository.countByStatus(OutboxStatus.FAILED),
                processedEventRepository.count()));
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
}
