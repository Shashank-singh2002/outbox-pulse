package com.outboxpulse.consumer;

import java.util.concurrent.atomic.AtomicInteger;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.boot.autoconfigure.condition.ConditionalOnProperty;
import org.springframework.kafka.annotation.KafkaListener;
import org.springframework.stereotype.Component;

/**
 * Listens to the Dead Letter Topic ({@code orders.events.dlq}) to observe and track unrecoverable messages.
 */
@Component
@ConditionalOnProperty(name = "outbox.consumer-enabled", havingValue = "true", matchIfMissing = true)
public class OrderDlqConsumer {

    private static final Logger log = LoggerFactory.getLogger(OrderDlqConsumer.class);

    private final AtomicInteger dlqMessageCount = new AtomicInteger(0);

    @KafkaListener(
            topics = "${outbox.dlq-topic:orders.events.dlq}",
            groupId = "${spring.kafka.consumer.group-id:outbox-pulse-orders}-dlq")
    public void onDeadLetter(ConsumerRecord<String, String> record) {
        int count = dlqMessageCount.incrementAndGet();
        log.error("Received message in DLQ topic={} key={} count={} payload={}",
                record.topic(), record.key(), count, record.value());
    }

    public int getDlqMessageCount() {
        return dlqMessageCount.get();
    }

    public void resetCount() {
        dlqMessageCount.set(0);
    }
}
