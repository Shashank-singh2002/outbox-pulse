package com.outboxpulse.relay;

import com.outboxpulse.config.OutboxProperties;
import com.outboxpulse.relay.OutboxClaimService.ClaimedOutboxEvent;
import java.nio.charset.StandardCharsets;
import java.time.Instant;
import java.util.concurrent.TimeUnit;
import org.apache.kafka.clients.producer.ProducerRecord;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.boot.autoconfigure.condition.ConditionalOnProperty;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.stereotype.Service;

/**
 * Polls claimed outbox events and publishes them to Kafka outside any database transaction.
 */
@Service
@ConditionalOnProperty(name = "outbox.relay-enabled", havingValue = "true", matchIfMissing = true)
public class OutboxRelayService {

    private static final Logger log = LoggerFactory.getLogger(OutboxRelayService.class);

    private final OutboxClaimService claimService;
    private final KafkaTemplate<String, String> kafkaTemplate;
    private final OutboxProperties properties;

    public OutboxRelayService(
            OutboxClaimService claimService,
            KafkaTemplate<String, String> kafkaTemplate,
            OutboxProperties properties) {
        this.claimService = claimService;
        this.kafkaTemplate = kafkaTemplate;
        this.properties = properties;
    }

    /**
     * Claims a batch of due outbox events and publishes each to Kafka.
     *
     * @return number of events successfully published in this pass
     */
    public int relayPendingEvents() {
        var batch = claimService.claimPendingBatch(Instant.now());
        if (batch.isEmpty()) {
            return 0;
        }

        int publishedCount = 0;
        for (var event : batch) {
            if (publishSingle(event)) {
                publishedCount++;
            }
        }
        return publishedCount;
    }

    private boolean publishSingle(ClaimedOutboxEvent event) {
        try {
            var record = buildProducerRecord(event);
            kafkaTemplate.send(record).get(properties.sendTimeoutSeconds(), TimeUnit.SECONDS);
            claimService.markPublished(event.id(), Instant.now());
            log.debug("Published outbox event id={} type={} aggregateId={}",
                    event.id(), event.eventType(), event.aggregateId());
            return true;
        } catch (InterruptedException ex) {
            Thread.currentThread().interrupt();
            claimService.recordFailure(event.id(), ex.getMessage(), Instant.now());
            log.warn("Interrupted while publishing outbox event id={}", event.id(), ex);
            return false;
        } catch (Exception ex) {
            var message = ex.getCause() != null ? ex.getCause().getMessage() : ex.getMessage();
            claimService.recordFailure(event.id(), message, Instant.now());
            log.warn("Failed to publish outbox event id={}: {}", event.id(), message);
            return false;
        }
    }

    private ProducerRecord<String, String> buildProducerRecord(ClaimedOutboxEvent event) {
        var record = new ProducerRecord<>(properties.topic(), event.aggregateId(), event.payload());
        record.headers().add("event_id", event.id().toString().getBytes(StandardCharsets.UTF_8));
        record.headers().add("event_type", event.eventType().getBytes(StandardCharsets.UTF_8));
        record.headers().add("aggregate_type", event.aggregateType().getBytes(StandardCharsets.UTF_8));
        return record;
    }
}
