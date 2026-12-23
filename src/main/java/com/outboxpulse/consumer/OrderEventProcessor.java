package com.outboxpulse.consumer;

import com.fasterxml.jackson.core.JsonProcessingException;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.outboxpulse.domain.ProcessedEventEntity;
import com.outboxpulse.event.OrderCreatedEvent;
import com.outboxpulse.repository.OrderRepository;
import com.outboxpulse.repository.ProcessedEventRepository;
import java.time.Instant;
import java.util.UUID;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.stereotype.Service;
import org.springframework.transaction.annotation.Transactional;

/**
 * Idempotently processes domain events by recording {@code event_id} in {@code processed_events}
 * inside the same database transaction as the downstream state update.
 */
@Service
public class OrderEventProcessor {

    private static final Logger log = LoggerFactory.getLogger(OrderEventProcessor.class);

    private final ProcessedEventRepository processedEventRepository;
    private final OrderRepository orderRepository;
    private final ObjectMapper objectMapper;

    public OrderEventProcessor(
            ProcessedEventRepository processedEventRepository,
            OrderRepository orderRepository,
            ObjectMapper objectMapper) {
        this.processedEventRepository = processedEventRepository;
        this.orderRepository = orderRepository;
        this.objectMapper = objectMapper;
    }

    /**
     * Processes an {@code ORDER_CREATED} event at most once.
     *
     * @return {@code true} if processed, {@code false} if skipped as a duplicate
     */
    @Transactional
    public boolean processOrderCreated(UUID headerEventId, String eventType, String payload) {
        var event = deserialize(payload);
        var eventId = headerEventId != null ? headerEventId : event.eventId();
        if (eventId == null) {
            throw new IllegalArgumentException("Missing event_id for order event");
        }

        if (processedEventRepository.existsById(eventId)) {
            log.info("Skipping duplicate eventId={} orderId={}", eventId, event.orderId());
            return false;
        }

        var now = Instant.now();
        processedEventRepository.saveAndFlush(ProcessedEventEntity.of(
                eventId,
                eventType != null ? eventType : "ORDER_CREATED",
                event.orderId().toString(),
                now));

        orderRepository.findById(event.orderId())
                .ifPresent(order -> order.markConfirmed(now));

        log.info("Processed eventId={} orderId={}", eventId, event.orderId());
        return true;
    }

    private OrderCreatedEvent deserialize(String payload) {
        try {
            return objectMapper.readValue(payload, OrderCreatedEvent.class);
        } catch (JsonProcessingException ex) {
            throw new IllegalArgumentException("Malformed OrderCreatedEvent payload", ex);
        }
    }
}
