package com.outboxpulse;

import static org.assertj.core.api.Assertions.assertThat;

import com.fasterxml.jackson.databind.ObjectMapper;
import com.outboxpulse.api.dto.CreateOrderRequest;
import com.outboxpulse.config.OutboxProperties;
import com.outboxpulse.domain.OutboxStatus;
import com.outboxpulse.event.OrderCreatedEvent;
import com.outboxpulse.relay.OutboxRelayService;
import com.outboxpulse.repository.OrderRepository;
import com.outboxpulse.repository.OutboxEventRepository;
import com.outboxpulse.service.OrderService;
import java.math.BigDecimal;
import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.util.List;
import java.util.Map;
import org.apache.kafka.clients.consumer.ConsumerConfig;
import org.apache.kafka.common.serialization.StringDeserializer;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.kafka.core.DefaultKafkaConsumerFactory;
import org.springframework.kafka.test.EmbeddedKafkaBroker;
import org.springframework.kafka.test.context.EmbeddedKafka;
import org.springframework.kafka.test.utils.KafkaTestUtils;
import org.springframework.test.context.ActiveProfiles;

@SpringBootTest(properties = {
        "outbox.relay-enabled=true",
        "outbox.scheduling-enabled=false",
        "spring.autoconfigure.exclude=",
        "spring.kafka.bootstrap-servers=${spring.embedded.kafka.brokers}"
})
@EmbeddedKafka(partitions = 1, topics = {"orders.events"})
@ActiveProfiles("test")
class OutboxRelayIntegrationTest {

    @Autowired
    private EmbeddedKafkaBroker embeddedKafkaBroker;

    @Autowired
    private OrderService orderService;

    @Autowired
    private OutboxRelayService outboxRelayService;

    @Autowired
    private OutboxEventRepository outboxEventRepository;

    @Autowired
    private OrderRepository orderRepository;

    @Autowired
    private OutboxProperties outboxProperties;

    @Autowired
    private ObjectMapper objectMapper;

    @BeforeEach
    void cleanUp() {
        outboxEventRepository.deleteAll();
        orderRepository.deleteAll();
    }

    @Test
    void relaysPendingOutboxEventToKafkaAndMarksPublished() throws Exception {
        var order = orderService.createOrder(new CreateOrderRequest(
                "cust-relay-1",
                "SKU-RELAY-01",
                3,
                new BigDecimal("299.97"),
                "USD"));

        int relayed = outboxRelayService.relayPendingEvents();
        assertThat(relayed).isEqualTo(1);

        var events = outboxEventRepository.findByAggregateIdOrderByCreatedAtAsc(order.id().toString());
        assertThat(events).hasSize(1);
        var outboxEvent = events.getFirst();
        assertThat(outboxEvent.getStatus()).isEqualTo(OutboxStatus.PUBLISHED);
        assertThat(outboxEvent.getPublishedAt()).isNotNull();
        assertThat(outboxEvent.getLastError()).isNull();

        Map<String, Object> consumerProps = KafkaTestUtils.consumerProps(
                "relay-test-group", "true", embeddedKafkaBroker);
        consumerProps.put(ConsumerConfig.AUTO_OFFSET_RESET_CONFIG, "earliest");
        consumerProps.put(ConsumerConfig.KEY_DESERIALIZER_CLASS_CONFIG, StringDeserializer.class);
        consumerProps.put(ConsumerConfig.VALUE_DESERIALIZER_CLASS_CONFIG, StringDeserializer.class);

        try (var consumer = new DefaultKafkaConsumerFactory<String, String>(consumerProps).createConsumer()) {
            consumer.subscribe(List.of(outboxProperties.topic()));
            var record = KafkaTestUtils.getSingleRecord(consumer, outboxProperties.topic(), Duration.ofSeconds(10));

            assertThat(record.key()).isEqualTo(order.id().toString());
            var payload = objectMapper.readValue(record.value(), OrderCreatedEvent.class);
            assertThat(payload.orderId()).isEqualTo(order.id());
            assertThat(payload.eventId()).isEqualTo(outboxEvent.getId());

            assertThat(new String(record.headers().lastHeader("event_id").value(), StandardCharsets.UTF_8))
                    .isEqualTo(outboxEvent.getId().toString());
            assertThat(new String(record.headers().lastHeader("event_type").value(), StandardCharsets.UTF_8))
                    .isEqualTo(OrderService.EVENT_TYPE_ORDER_CREATED);
            assertThat(new String(record.headers().lastHeader("aggregate_type").value(), StandardCharsets.UTF_8))
                    .isEqualTo(OrderService.AGGREGATE_TYPE_ORDER);
        }
    }
}
