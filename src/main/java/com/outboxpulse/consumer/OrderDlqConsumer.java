package com.outboxpulse.consumer;

import com.outboxpulse.domain.DeadLetterEventEntity;
import com.outboxpulse.event.OutboxActivityEvent;
import com.outboxpulse.repository.DeadLetterEventRepository;
import java.nio.charset.StandardCharsets;
import java.time.Instant;
import java.util.UUID;
import java.util.concurrent.atomic.AtomicInteger;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.boot.autoconfigure.condition.ConditionalOnProperty;
import org.springframework.context.ApplicationEventPublisher;
import org.springframework.kafka.annotation.KafkaListener;
import org.springframework.stereotype.Component;
import org.springframework.transaction.annotation.Transactional;

/**
 * Listens to the Dead Letter Topic ({@code orders.events.dlq}), persists quarantined records,
 * and broadcasts SSE notifications.
 */
@Component
@ConditionalOnProperty(name = "outbox.consumer-enabled", havingValue = "true", matchIfMissing = true)
public class OrderDlqConsumer {

    private static final Logger log = LoggerFactory.getLogger(OrderDlqConsumer.class);

    private final AtomicInteger dlqMessageCount = new AtomicInteger(0);
    private final DeadLetterEventRepository deadLetterEventRepository;
    private final ApplicationEventPublisher eventPublisher;

    public OrderDlqConsumer(
            DeadLetterEventRepository deadLetterEventRepository,
            ApplicationEventPublisher eventPublisher) {
        this.deadLetterEventRepository = deadLetterEventRepository;
        this.eventPublisher = eventPublisher;
    }

    @KafkaListener(
            topics = "${outbox.dlq-topic:orders.events.dlq}",
            groupId = "${spring.kafka.consumer.group-id:outbox-pulse-orders}-dlq")
    @Transactional
    public void onDeadLetter(ConsumerRecord<String, String> record) {
        int count = dlqMessageCount.incrementAndGet();
        var now = Instant.now();
        var originalEventId = extractHeader(record, "event_id");
        var exceptionMsg = extractHeader(record, "kafka_dlt-exception-message");

        deadLetterEventRepository.save(DeadLetterEventEntity.quarantined(
                UUID.randomUUID(),
                originalEventId,
                record.topic(),
                record.key(),
                record.value() != null ? record.value() : "",
                exceptionMsg != null ? exceptionMsg : "Routed to DLQ after consumer retries exhausted",
                now));

        eventPublisher.publishEvent(new OutboxActivityEvent(
                now,
                "DLQ_RECEIVED",
                record.key() != null ? record.key() : "unknown",
                "Quarantined poison-pill message in " + record.topic()));

        log.error("Received message in DLQ topic={} key={} count={} payload={}",
                record.topic(), record.key(), count, record.value());
    }

    public int getDlqMessageCount() {
        return dlqMessageCount.get();
    }

    public void resetCount() {
        dlqMessageCount.set(0);
    }

    private static String extractHeader(ConsumerRecord<String, String> record, String headerName) {
        var header = record.headers().lastHeader(headerName);
        return header == null ? null : new String(header.value(), StandardCharsets.UTF_8);
    }
}
