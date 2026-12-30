package com.outboxpulse.service;

import com.fasterxml.jackson.core.JsonProcessingException;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.outboxpulse.api.dto.CreateOrderRequest;
import com.outboxpulse.api.dto.OrderResponse;
import com.outboxpulse.api.dto.OrderTimelineResponse;
import com.outboxpulse.api.dto.OutboxEventResponse;
import com.outboxpulse.domain.HttpIdempotencyEntity;
import com.outboxpulse.domain.OrderEntity;
import com.outboxpulse.domain.OrderStatus;
import com.outboxpulse.domain.OutboxEventEntity;
import com.outboxpulse.event.OutboxActivityEvent;
import com.outboxpulse.event.OrderCancelledEvent;
import com.outboxpulse.event.OrderCreatedEvent;
import com.outboxpulse.repository.HttpIdempotencyRepository;
import com.outboxpulse.repository.OrderRepository;
import com.outboxpulse.repository.OutboxEventRepository;
import com.outboxpulse.repository.ProcessedEventRepository;
import java.nio.charset.StandardCharsets;
import java.security.MessageDigest;
import java.security.NoSuchAlgorithmException;
import java.time.Instant;
import java.util.HexFormat;
import java.util.List;
import java.util.UUID;
import org.springframework.context.ApplicationEventPublisher;
import org.springframework.stereotype.Service;
import org.springframework.transaction.annotation.Transactional;

/**
 * Coordinates order lifecycle operations and guarantees atomic outbox event persistence.
 */
@Service
public class OrderService {

    public static final String AGGREGATE_TYPE_ORDER = "ORDER";
    public static final String EVENT_TYPE_ORDER_CREATED = "ORDER_CREATED";
    public static final String EVENT_TYPE_ORDER_CANCELLED = "ORDER_CANCELLED";

    private final OrderRepository orderRepository;
    private final OutboxEventRepository outboxEventRepository;
    private final HttpIdempotencyRepository httpIdempotencyRepository;
    private final ProcessedEventRepository processedEventRepository;
    private final ObjectMapper objectMapper;
    private final ApplicationEventPublisher eventPublisher;

    public OrderService(
            OrderRepository orderRepository,
            OutboxEventRepository outboxEventRepository,
            HttpIdempotencyRepository httpIdempotencyRepository,
            ProcessedEventRepository processedEventRepository,
            ObjectMapper objectMapper,
            ApplicationEventPublisher eventPublisher) {
        this.orderRepository = orderRepository;
        this.outboxEventRepository = outboxEventRepository;
        this.httpIdempotencyRepository = httpIdempotencyRepository;
        this.processedEventRepository = processedEventRepository;
        this.objectMapper = objectMapper;
        this.eventPublisher = eventPublisher;
    }

    /**
     * Persists the new order and its {@code ORDER_CREATED} outbox event in a single local transaction.
     */
    @Transactional
    public OrderResponse createOrder(CreateOrderRequest request) {
        return createOrder(request, null);
    }

    /**
     * Persists the new order and its {@code ORDER_CREATED} outbox event atomically,
     * honoring an optional HTTP {@code Idempotency-Key}.
     */
    @Transactional
    public OrderResponse createOrder(CreateOrderRequest request, String idempotencyKey) {
        String normalizedKey = idempotencyKey == null || idempotencyKey.isBlank() ? null : idempotencyKey.trim();
        String requestHash = normalizedKey != null ? hashRequest(request) : null;

        if (normalizedKey != null) {
            var existing = httpIdempotencyRepository.findById(normalizedKey);
            if (existing.isPresent()) {
                var record = existing.get();
                if (!record.getRequestHash().equals(requestHash)) {
                    throw new IllegalStateException(
                            "Idempotency-Key already used with a different request payload: " + normalizedKey);
                }
                return getOrder(record.getOrderId());
            }
        }

        var now = Instant.now();
        var orderId = UUID.randomUUID();
        var eventId = UUID.randomUUID();

        var order = OrderEntity.create(
                orderId,
                request.customerId(),
                request.productSku(),
                request.quantity(),
                request.totalAmount(),
                request.currency(),
                now);
        orderRepository.save(order);

        var event = new OrderCreatedEvent(
                eventId,
                orderId,
                order.getCustomerId(),
                order.getProductSku(),
                order.getQuantity(),
                order.getTotalAmount(),
                order.getCurrency(),
                now);
        var outboxEvent = OutboxEventEntity.pending(
                eventId,
                AGGREGATE_TYPE_ORDER,
                orderId.toString(),
                EVENT_TYPE_ORDER_CREATED,
                serializeEvent(event),
                now);
        outboxEventRepository.save(outboxEvent);

        if (normalizedKey != null) {
            httpIdempotencyRepository.save(
                    HttpIdempotencyEntity.of(normalizedKey, requestHash, orderId, now));
        }

        eventPublisher.publishEvent(new OutboxActivityEvent(
                now,
                EVENT_TYPE_ORDER_CREATED,
                orderId.toString(),
                "Created order for " + order.getCustomerId() + " (" + order.getProductSku() + ")"));

        return OrderResponse.from(order);
    }

    /**
     * Retrieves an existing order by identifier.
     */
    @Transactional(readOnly = true)
    public OrderResponse getOrder(UUID orderId) {
        var order = orderRepository.findById(orderId)
                .orElseThrow(() -> new OrderNotFoundException(orderId));
        return OrderResponse.from(order);
    }

    /**
     * Returns the full audit timeline for an order across {@code orders}, {@code outbox_events},
     * and {@code processed_events}.
     */
    @Transactional(readOnly = true)
    public OrderTimelineResponse getOrderTimeline(UUID orderId) {
        var order = getOrder(orderId);
        var aggregateId = orderId.toString();
        var outboxEvents = outboxEventRepository.findByAggregateIdOrderByCreatedAtAsc(aggregateId).stream()
                .map(OutboxEventResponse::from)
                .toList();
        var processedEvents = processedEventRepository.findByAggregateIdOrderByProcessedAtAsc(aggregateId).stream()
                .map(OrderTimelineResponse.ProcessedEventSummary::from)
                .toList();
        return new OrderTimelineResponse(order, outboxEvents, processedEvents);
    }

    /**
     * Lists up to 50 most recently created orders.
     */
    @Transactional(readOnly = true)
    public List<OrderResponse> listRecentOrders() {
        return orderRepository.findTop50ByOrderByCreatedAtDesc().stream()
                .map(OrderResponse::from)
                .toList();
    }

    /**
     * Cancels an order and atomically records an {@code ORDER_CANCELLED} outbox event.
     */
    @Transactional
    public OrderResponse cancelOrder(UUID orderId) {
        var order = orderRepository.findById(orderId)
                .orElseThrow(() -> new OrderNotFoundException(orderId));
        if (order.getStatus() == OrderStatus.CANCELLED) {
            throw new IllegalStateException("Order is already cancelled: " + orderId);
        }

        var now = Instant.now();
        order.markCancelled(now);

        var eventId = UUID.randomUUID();
        var event = new OrderCancelledEvent(eventId, orderId, order.getCustomerId(), now);
        var outboxEvent = OutboxEventEntity.pending(
                eventId,
                AGGREGATE_TYPE_ORDER,
                orderId.toString(),
                EVENT_TYPE_ORDER_CANCELLED,
                serializeEvent(event),
                now);
        outboxEventRepository.save(outboxEvent);

        eventPublisher.publishEvent(new OutboxActivityEvent(
                now,
                EVENT_TYPE_ORDER_CANCELLED,
                orderId.toString(),
                "Cancelled order for " + order.getCustomerId()));

        return OrderResponse.from(order);
    }

    private String serializeEvent(Object event) {
        try {
            return objectMapper.writeValueAsString(event);
        } catch (JsonProcessingException ex) {
            throw new IllegalStateException("Failed to serialize domain event", ex);
        }
    }

    private static String hashRequest(CreateOrderRequest request) {
        var canonical = String.join("|",
                request.customerId(),
                request.productSku(),
                String.valueOf(request.quantity()),
                request.totalAmount().stripTrailingZeros().toPlainString(),
                request.currency());
        try {
            byte[] digest = MessageDigest.getInstance("SHA-256")
                    .digest(canonical.getBytes(StandardCharsets.UTF_8));
            return HexFormat.of().formatHex(digest);
        } catch (NoSuchAlgorithmException ex) {
            throw new IllegalStateException("SHA-256 unavailable", ex);
        }
    }
}
