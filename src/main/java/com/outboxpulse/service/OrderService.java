package com.outboxpulse.service;

import com.fasterxml.jackson.core.JsonProcessingException;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.outboxpulse.api.dto.CreateOrderRequest;
import com.outboxpulse.api.dto.OrderResponse;
import com.outboxpulse.domain.OrderEntity;
import com.outboxpulse.domain.OrderStatus;
import com.outboxpulse.domain.OutboxEventEntity;
import com.outboxpulse.event.OrderCancelledEvent;
import com.outboxpulse.event.OrderCreatedEvent;
import com.outboxpulse.repository.OrderRepository;
import com.outboxpulse.repository.OutboxEventRepository;
import java.time.Instant;
import java.util.List;
import java.util.UUID;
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
    private final ObjectMapper objectMapper;

    public OrderService(
            OrderRepository orderRepository,
            OutboxEventRepository outboxEventRepository,
            ObjectMapper objectMapper) {
        this.orderRepository = orderRepository;
        this.outboxEventRepository = outboxEventRepository;
        this.objectMapper = objectMapper;
    }

    /**
     * Persists the new order and its {@code ORDER_CREATED} outbox event in a single local transaction.
     */
    @Transactional
    public OrderResponse createOrder(CreateOrderRequest request) {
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

        return OrderResponse.from(order);
    }

    private String serializeEvent(Object event) {
        try {
            return objectMapper.writeValueAsString(event);
        } catch (JsonProcessingException ex) {
            throw new IllegalStateException("Failed to serialize domain event", ex);
        }
    }
}
