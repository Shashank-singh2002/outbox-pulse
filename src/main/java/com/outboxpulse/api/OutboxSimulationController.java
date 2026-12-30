package com.outboxpulse.api;

import com.outboxpulse.api.dto.CreateOrderRequest;
import com.outboxpulse.api.dto.DeadLetterEventResponse;
import com.outboxpulse.config.OutboxProperties;
import com.outboxpulse.consumer.OrderEventProcessor;
import com.outboxpulse.domain.DeadLetterEventEntity;
import com.outboxpulse.domain.OrderStatus;
import com.outboxpulse.domain.OutboxStatus;
import com.outboxpulse.event.OutboxActivityEvent;
import com.outboxpulse.repository.DeadLetterEventRepository;
import com.outboxpulse.repository.OrderRepository;
import com.outboxpulse.repository.OutboxEventRepository;
import com.outboxpulse.service.OrderService;
import java.math.BigDecimal;
import java.time.Instant;
import java.util.List;
import java.util.UUID;
import org.springframework.context.ApplicationEventPublisher;
import org.springframework.http.ResponseEntity;
import org.springframework.transaction.annotation.Transactional;
import org.springframework.web.bind.annotation.PostMapping;
import org.springframework.web.bind.annotation.RequestMapping;
import org.springframework.web.bind.annotation.RestController;

/**
 * Interactive simulation endpoints allowing live demonstrations of the full
 * Transactional Outbox pipeline, idempotent deduplication, and failure/retry recovery.
 */
@RestController
@RequestMapping("/api/v1/outbox/simulate")
public class OutboxSimulationController {

    private final OrderService orderService;
    private final OrderEventProcessor orderEventProcessor;
    private final OutboxEventRepository outboxEventRepository;
    private final OrderRepository orderRepository;
    private final DeadLetterEventRepository deadLetterEventRepository;
    private final OutboxProperties properties;
    private final ApplicationEventPublisher eventPublisher;

    public OutboxSimulationController(
            OrderService orderService,
            OrderEventProcessor orderEventProcessor,
            OutboxEventRepository outboxEventRepository,
            OrderRepository orderRepository,
            DeadLetterEventRepository deadLetterEventRepository,
            OutboxProperties properties,
            ApplicationEventPublisher eventPublisher) {
        this.orderService = orderService;
        this.orderEventProcessor = orderEventProcessor;
        this.outboxEventRepository = outboxEventRepository;
        this.orderRepository = orderRepository;
        this.deadLetterEventRepository = deadLetterEventRepository;
        this.properties = properties;
        this.eventPublisher = eventPublisher;
    }

    /**
     * Executes an end-to-end happy-path simulation:
     * atomic DB write -> outbox relay publish -> idempotent consumer confirmation -> duplicate skip.
     */
    @PostMapping("/happy-path")
    @Transactional
    public ResponseEntity<SimulationResult> simulateHappyPath() {
        var order = orderService.createOrder(new CreateOrderRequest(
                "demo-user-" + UUID.randomUUID().toString().substring(0, 4),
                "SKU-OUTBOX-PRO",
                1,
                new BigDecimal("299.00"),
                "USD"));

        var outboxEvent = outboxEventRepository
                .findByAggregateIdOrderByCreatedAtAsc(order.id().toString())
                .getFirst();

        var now = Instant.now();
        outboxEvent.markPublished(now);
        eventPublisher.publishEvent(new OutboxActivityEvent(
                now,
                "OUTBOX_PUBLISHED",
                order.id().toString(),
                "Relayed eventId=" + outboxEvent.getId() + " to " + properties.topic()));

        boolean firstProcessed = orderEventProcessor.processOrderCreated(
                outboxEvent.getId(),
                outboxEvent.getEventType(),
                outboxEvent.getPayload());
        boolean duplicateProcessed = orderEventProcessor.processOrderCreated(
                outboxEvent.getId(),
                outboxEvent.getEventType(),
                outboxEvent.getPayload());

        if (!duplicateProcessed) {
            eventPublisher.publishEvent(new OutboxActivityEvent(
                    Instant.now(),
                    "DUPLICATE_SKIPPED",
                    order.id().toString(),
                    "Idempotent consumer skipped duplicate eventId=" + outboxEvent.getId()));
        }

        var finalStatus = orderRepository.findById(order.id())
                .map(o -> o.getStatus())
                .orElse(OrderStatus.CREATED);

        return ResponseEntity.ok(new SimulationResult(
                order.id(),
                outboxEvent.getId(),
                finalStatus,
                outboxEvent.getStatus(),
                firstProcessed,
                !duplicateProcessed,
                List.of(
                        "1. Persisted Order + OutboxEvent (PENDING) in one PostgreSQL transaction",
                        "2. Relayed ORDER_CREATED to Kafka topic " + properties.topic() + " (PUBLISHED)",
                        "3. Idempotent consumer recorded event_id and confirmed Order (CONFIRMED)",
                        "4. Re-delivered duplicate event_id and safely skipped side effects")));
    }

    /**
     * Simulates exhausted Kafka broker retries so an event enters {@code FAILED} state
     * and can be manually replayed via {@code POST /api/v1/outbox/{id}/retry}.
     */
    @PostMapping("/failure")
    @Transactional
    public ResponseEntity<SimulationResult> simulateBrokerFailure() {
        var order = orderService.createOrder(new CreateOrderRequest(
                "chaos-user-" + UUID.randomUUID().toString().substring(0, 4),
                "SKU-CHAOS-01",
                1,
                new BigDecimal("99.00"),
                "USD"));

        var outboxEvent = outboxEventRepository
                .findByAggregateIdOrderByCreatedAtAsc(order.id().toString())
                .getFirst();

        var now = Instant.now();
        for (int i = 0; i < properties.maxRetries(); i++) {
            outboxEvent.recordFailure(
                    "Simulated Kafka broker timeout (attempt " + (i + 1) + ")",
                    now.plusSeconds(i),
                    properties.maxRetries(),
                    properties.baseBackoffSeconds());
        }

        eventPublisher.publishEvent(new OutboxActivityEvent(
                Instant.now(),
                "OUTBOX_FAILED",
                order.id().toString(),
                "Outbox event exhausted " + properties.maxRetries() + " retries -> FAILED"));

        return ResponseEntity.ok(new SimulationResult(
                order.id(),
                outboxEvent.getId(),
                OrderStatus.CREATED,
                OutboxStatus.FAILED,
                false,
                false,
                List.of(
                        "1. Persisted Order + OutboxEvent (PENDING) atomically",
                        "2. Simulated " + properties.maxRetries() + " consecutive Kafka delivery failures",
                        "3. Event transitioned to FAILED — click Retry in the Outbox Queue to replay")));
    }

    /**
     * Simulates a poison-pill message landing in the Dead-Letter Queue ({@code dead_letter_events}).
     */
    @PostMapping("/dlq")
    @Transactional
    public ResponseEntity<DeadLetterEventResponse> simulatePoisonPillToDlq() {
        var now = Instant.now();
        var dlqId = UUID.randomUUID();
        var orderId = UUID.randomUUID().toString();
        var eventId = UUID.randomUUID().toString();

        var dlqEntity = DeadLetterEventEntity.quarantined(
                dlqId,
                eventId,
                properties.dlqTopic(),
                orderId,
                "{\"eventId\":\"" + eventId + "\",\"orderId\":\"" + orderId + "\",\"corruptPayload\":true}",
                "JsonParseException: Unexpected character in poison-pill payload",
                now);
        deadLetterEventRepository.save(dlqEntity);

        eventPublisher.publishEvent(new OutboxActivityEvent(
                now,
                "DLQ_RECEIVED",
                orderId,
                "Poison-pill message quarantined in " + properties.dlqTopic()));

        return ResponseEntity.ok(DeadLetterEventResponse.from(dlqEntity));
    }

    public record SimulationResult(
            UUID orderId,
            UUID eventId,
            OrderStatus orderStatus,
            OutboxStatus outboxStatus,
            boolean firstDeliveryProcessed,
            boolean duplicateSafelySkipped,
            List<String> steps) {
    }
}
