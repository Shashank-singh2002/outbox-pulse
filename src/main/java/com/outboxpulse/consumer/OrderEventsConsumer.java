package com.outboxpulse.consumer;

import java.nio.charset.StandardCharsets;
import java.util.UUID;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.springframework.boot.autoconfigure.condition.ConditionalOnProperty;
import org.springframework.kafka.annotation.KafkaListener;
import org.springframework.stereotype.Component;

/**
 * Consumes order domain events from Kafka and delegates to {@link OrderEventProcessor}.
 */
@Component
@ConditionalOnProperty(name = "outbox.consumer-enabled", havingValue = "true", matchIfMissing = true)
public class OrderEventsConsumer {

    private final OrderEventProcessor processor;

    public OrderEventsConsumer(OrderEventProcessor processor) {
        this.processor = processor;
    }

    @KafkaListener(
            topics = "${outbox.topic:orders.events}",
            groupId = "${spring.kafka.consumer.group-id:outbox-pulse-orders}")
    public void onMessage(ConsumerRecord<String, String> record) {
        var eventId = extractUuidHeader(record, "event_id");
        var eventType = extractStringHeader(record, "event_type");
        processor.processOrderCreated(eventId, eventType, record.value());
    }

    private static UUID extractUuidHeader(ConsumerRecord<String, String> record, String headerName) {
        var raw = extractStringHeader(record, headerName);
        return raw == null || raw.isBlank() ? null : UUID.fromString(raw);
    }

    private static String extractStringHeader(ConsumerRecord<String, String> record, String headerName) {
        var header = record.headers().lastHeader(headerName);
        return header == null ? null : new String(header.value(), StandardCharsets.UTF_8);
    }
}
