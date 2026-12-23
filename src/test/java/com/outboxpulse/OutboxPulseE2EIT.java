package com.outboxpulse;

import static org.assertj.core.api.Assertions.assertThat;

import com.outboxpulse.api.dto.CreateOrderRequest;
import com.outboxpulse.api.dto.OrderResponse;
import com.outboxpulse.config.OutboxProperties;
import com.outboxpulse.consumer.OrderDlqConsumer;
import com.outboxpulse.domain.OrderStatus;
import com.outboxpulse.domain.OutboxStatus;
import com.outboxpulse.repository.OrderRepository;
import com.outboxpulse.repository.OutboxEventRepository;
import com.outboxpulse.repository.ProcessedEventRepository;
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
import org.springframework.boot.test.web.client.TestRestTemplate;
import org.springframework.boot.testcontainers.service.connection.ServiceConnection;
import org.springframework.http.HttpStatus;
import org.springframework.kafka.core.KafkaTemplate;
import org.testcontainers.containers.KafkaContainer;
import org.testcontainers.containers.PostgreSQLContainer;
import org.testcontainers.junit.jupiter.Container;
import org.testcontainers.junit.jupiter.Testcontainers;
import org.testcontainers.utility.DockerImageName;

@Testcontainers
@SpringBootTest(
        webEnvironment = SpringBootTest.WebEnvironment.RANDOM_PORT,
        properties = {
                "outbox.relay-enabled=true",
                "outbox.consumer-enabled=true",
                "outbox.scheduling-enabled=true",
                "outbox.poll-interval-ms=200",
                "spring.jpa.hibernate.ddl-auto=validate",
                "spring.kafka.consumer.group-id=outbox-pulse-e2e"
        }
)
class OutboxPulseE2EIT {

    @Container
    @ServiceConnection
    static PostgreSQLContainer<?> postgres = new PostgreSQLContainer<>("postgres:16-alpine");

    @Container
    @ServiceConnection
    static KafkaContainer kafka = new KafkaContainer(DockerImageName.parse("confluentinc/cp-kafka:7.6.1"));

    @Autowired
    private TestRestTemplate restTemplate;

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
    void fullOutboxFlowFromHttpToPostgresToKafkaToIdempotentConsumer() throws Exception {
        var request = new CreateOrderRequest(
                "cust-e2e-1",
                "SKU-E2E-01",
                2,
                new BigDecimal("499.90"),
                "USD");

        var createResponse = restTemplate.postForEntity("/api/v1/orders", request, OrderResponse.class);
        assertThat(createResponse.getStatusCode()).isEqualTo(HttpStatus.CREATED);
        var created = createResponse.getBody();
        assertThat(created).isNotNull();

        // Scheduled relay + consumer should publish to Kafka and confirm the order
        awaitUntil(Duration.ofSeconds(15), () -> {
            var order = orderRepository.findById(created.id()).orElse(null);
            return order != null && order.getStatus() == OrderStatus.CONFIRMED;
        });

        var outboxEvents = outboxEventRepository.findByAggregateIdOrderByCreatedAtAsc(created.id().toString());
        assertThat(outboxEvents).hasSize(1);
        assertThat(outboxEvents.getFirst().getStatus()).isEqualTo(OutboxStatus.PUBLISHED);
        assertThat(processedEventRepository.count()).isEqualTo(1);

        var fetched = restTemplate.getForEntity("/api/v1/orders/" + created.id(), OrderResponse.class);
        assertThat(fetched.getStatusCode()).isEqualTo(HttpStatus.OK);
        assertThat(fetched.getBody()).isNotNull();
        assertThat(fetched.getBody().status()).isEqualTo(OrderStatus.CONFIRMED);

        // Re-deliver duplicate event and verify idempotency
        var duplicate = new ProducerRecord<>(
                outboxProperties.topic(),
                created.id().toString(),
                outboxEvents.getFirst().getPayload());
        duplicate.headers().add("event_id", outboxEvents.getFirst().getId().toString().getBytes(StandardCharsets.UTF_8));
        duplicate.headers().add("event_type", "ORDER_CREATED".getBytes(StandardCharsets.UTF_8));
        kafkaTemplate.send(duplicate).get();

        Thread.sleep(500);
        assertThat(processedEventRepository.count()).isEqualTo(1);
    }

    @Test
    void malformedEventRoutesToDeadLetterTopic() throws Exception {
        var poison = new ProducerRecord<>(
                outboxProperties.topic(),
                UUID.randomUUID().toString(),
                "{broken-payload");
        poison.headers().add("event_id", UUID.randomUUID().toString().getBytes(StandardCharsets.UTF_8));
        poison.headers().add("event_type", "ORDER_CREATED".getBytes(StandardCharsets.UTF_8));

        kafkaTemplate.send(poison).get();

        awaitUntil(Duration.ofSeconds(15), () -> dlqConsumer.getDlqMessageCount() == 1);
        assertThat(dlqConsumer.getDlqMessageCount()).isEqualTo(1);
    }

    private static void awaitUntil(Duration timeout, BooleanSupplier condition) throws InterruptedException {
        long deadline = System.nanoTime() + timeout.toNanos();
        while (System.nanoTime() < deadline) {
            if (condition.getAsBoolean()) {
                return;
            }
            Thread.sleep(150);
        }
        assertThat(condition.getAsBoolean()).isTrue();
    }
}
