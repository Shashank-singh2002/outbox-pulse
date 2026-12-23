package com.outboxpulse;

import static org.assertj.core.api.Assertions.assertThat;

import com.outboxpulse.api.dto.CreateOrderRequest;
import com.outboxpulse.config.OutboxProperties;
import com.outboxpulse.consumer.OrderDlqConsumer;
import com.outboxpulse.domain.OrderStatus;
import com.outboxpulse.relay.OutboxRelayService;
import com.outboxpulse.repository.OrderRepository;
import com.outboxpulse.repository.OutboxEventRepository;
import com.outboxpulse.repository.ProcessedEventRepository;
import com.outboxpulse.service.OrderService;
import java.math.BigDecimal;
import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.util.UUID;
import java.util.function.BooleanSupplier;
import org.apache.kafka.clients.producer.ProducerRecord;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.kafka.test.context.EmbeddedKafka;
import org.springframework.test.annotation.DirtiesContext;
import org.springframework.test.context.ActiveProfiles;

@SpringBootTest(properties = {
        "outbox.relay-enabled=true",
        "outbox.consumer-enabled=true",
        "outbox.scheduling-enabled=false",
        "spring.autoconfigure.exclude=",
        "spring.kafka.bootstrap-servers=${spring.embedded.kafka.brokers}",
        "spring.kafka.consumer.group-id=idempotent-consumer-test"
})
@EmbeddedKafka(partitions = 1, topics = {"orders.events", "orders.events.dlq"})
@ActiveProfiles("test")
@DirtiesContext
class IdempotentConsumerIntegrationTest {

    @Autowired
    private OrderService orderService;

    @Autowired
    private OutboxRelayService outboxRelayService;

    @Autowired
    private OrderRepository orderRepository;

    @Autowired
    private OutboxEventRepository outboxEventRepository;

    @Autowired
    private ProcessedEventRepository processedEventRepository;

    @Autowired
    private KafkaTemplate<String, String> kafkaTemplate;

    @Autowired
    private OutboxProperties outboxProperties;

    @Autowired
    private OrderDlqConsumer dlqConsumer;

    @BeforeEach
    void cleanUp() {
        processedEventRepository.deleteAll();
        outboxEventRepository.deleteAll();
        orderRepository.deleteAll();
        dlqConsumer.resetCount();
    }

    @Test
    void processesOrderCreatedOnceEvenWhenDeliveredTwice() throws Exception {
        var order = orderService.createOrder(new CreateOrderRequest(
                "cust-idemp-1",
                "SKU-IDEMP-01",
                1,
                new BigDecimal("149.50"),
                "USD"));

        assertThat(outboxRelayService.relayPendingEvents()).isEqualTo(1);

        awaitUntil(Duration.ofSeconds(10), () ->
                orderRepository.findById(order.id())
                        .map(o -> o.getStatus() == OrderStatus.CONFIRMED)
                        .orElse(false));

        assertThat(processedEventRepository.count()).isEqualTo(1);

        var outboxEvent = outboxEventRepository.findByAggregateIdOrderByCreatedAtAsc(order.id().toString()).getFirst();
        var duplicateRecord = new ProducerRecord<>(
                outboxProperties.topic(),
                order.id().toString(),
                outboxEvent.getPayload());
        duplicateRecord.headers().add("event_id", outboxEvent.getId().toString().getBytes(StandardCharsets.UTF_8));
        duplicateRecord.headers().add("event_type", "ORDER_CREATED".getBytes(StandardCharsets.UTF_8));
        kafkaTemplate.send(duplicateRecord).get();

        // Give the listener a brief window to consume the duplicate
        Thread.sleep(500);

        assertThat(processedEventRepository.count()).isEqualTo(1);
        assertThat(orderRepository.findById(order.id()).orElseThrow().getStatus())
                .isEqualTo(OrderStatus.CONFIRMED);
    }

    @Test
    void routesMalformedMessageToDlqAfterRetries() throws Exception {
        var poisonRecord = new ProducerRecord<>(
                outboxProperties.topic(),
                UUID.randomUUID().toString(),
                "{malformed-json");
        poisonRecord.headers().add("event_id", UUID.randomUUID().toString().getBytes(StandardCharsets.UTF_8));
        poisonRecord.headers().add("event_type", "ORDER_CREATED".getBytes(StandardCharsets.UTF_8));

        kafkaTemplate.send(poisonRecord).get();

        awaitUntil(Duration.ofSeconds(10), () -> dlqConsumer.getDlqMessageCount() == 1);
        assertThat(dlqConsumer.getDlqMessageCount()).isEqualTo(1);
    }

    private static void awaitUntil(Duration timeout, BooleanSupplier condition) throws InterruptedException {
        long deadline = System.nanoTime() + timeout.toNanos();
        while (System.nanoTime() < deadline) {
            if (condition.getAsBoolean()) {
                return;
            }
            Thread.sleep(100);
        }
        assertThat(condition.getAsBoolean()).isTrue();
    }
}
