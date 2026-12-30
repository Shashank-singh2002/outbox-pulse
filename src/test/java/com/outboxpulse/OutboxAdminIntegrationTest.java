package com.outboxpulse;

import static org.assertj.core.api.Assertions.assertThat;
import static org.springframework.test.web.servlet.request.MockMvcRequestBuilders.get;
import static org.springframework.test.web.servlet.request.MockMvcRequestBuilders.post;
import static org.springframework.test.web.servlet.result.MockMvcResultMatchers.jsonPath;
import static org.springframework.test.web.servlet.result.MockMvcResultMatchers.status;

import com.fasterxml.jackson.databind.ObjectMapper;
import com.outboxpulse.api.dto.CreateOrderRequest;
import com.outboxpulse.api.dto.OrderResponse;
import com.outboxpulse.domain.OutboxEventEntity;
import com.outboxpulse.domain.OutboxStatus;
import com.outboxpulse.repository.OrderRepository;
import com.outboxpulse.repository.OutboxEventRepository;
import com.outboxpulse.repository.ProcessedEventRepository;
import java.math.BigDecimal;
import java.time.Instant;
import java.util.UUID;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.autoconfigure.web.servlet.AutoConfigureMockMvc;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.http.MediaType;
import org.springframework.test.context.ActiveProfiles;
import org.springframework.test.web.servlet.MockMvc;

@SpringBootTest
@AutoConfigureMockMvc
@ActiveProfiles("test")
class OutboxAdminIntegrationTest {

    @Autowired
    private MockMvc mockMvc;

    @Autowired
    private ObjectMapper objectMapper;

    @Autowired
    private OrderRepository orderRepository;

    @Autowired
    private OutboxEventRepository outboxEventRepository;

    @Autowired
    private ProcessedEventRepository processedEventRepository;

    @BeforeEach
    void cleanUp() {
        processedEventRepository.deleteAll();
        outboxEventRepository.deleteAll();
        orderRepository.deleteAll();
    }

    @Test
    void listsOrdersAndCancelEmitsOrderCancelledOutboxEvent() throws Exception {
        var request = new CreateOrderRequest(
                "cust-admin-1",
                "SKU-ADMIN-01",
                1,
                new BigDecimal("199.00"),
                "USD");

        var createResult = mockMvc.perform(post("/api/v1/orders")
                        .contentType(MediaType.APPLICATION_JSON)
                        .content(objectMapper.writeValueAsString(request)))
                .andExpect(status().isCreated())
                .andReturn();

        var created = objectMapper.readValue(
                createResult.getResponse().getContentAsString(),
                OrderResponse.class);

        mockMvc.perform(get("/api/v1/orders"))
                .andExpect(status().isOk())
                .andExpect(jsonPath("$[0].id").value(created.id().toString()));

        mockMvc.perform(post("/api/v1/orders/{id}/cancel", created.id()))
                .andExpect(status().isOk())
                .andExpect(jsonPath("$.status").value("CANCELLED"));

        // Cancelling a second time returns 409 Conflict
        mockMvc.perform(post("/api/v1/orders/{id}/cancel", created.id()))
                .andExpect(status().isConflict());

        var events = outboxEventRepository.findByAggregateIdOrderByCreatedAtAsc(created.id().toString());
        assertThat(events).hasSize(2);
        assertThat(events.get(0).getEventType()).isEqualTo("ORDER_CREATED");
        assertThat(events.get(1).getEventType()).isEqualTo("ORDER_CANCELLED");

        mockMvc.perform(get("/api/v1/outbox/stats"))
                .andExpect(status().isOk())
                .andExpect(jsonPath("$.totalOrders").value(1))
                .andExpect(jsonPath("$.pendingEvents").value(2))
                .andExpect(jsonPath("$.publishedEvents").value(0))
                .andExpect(jsonPath("$.failedEvents").value(0));
    }

    @Test
    void retriesFailedOutboxEventAndRejectsNonFailedRetry() throws Exception {
        var now = Instant.now();
        var failedEvent = OutboxEventEntity.pending(
                UUID.randomUUID(),
                "ORDER",
                UUID.randomUUID().toString(),
                "ORDER_CREATED",
                "{}",
                now);
        failedEvent.recordFailure("Broker down", now, 1, 1);
        assertThat(failedEvent.getStatus()).isEqualTo(OutboxStatus.FAILED);
        outboxEventRepository.save(failedEvent);

        mockMvc.perform(get("/api/v1/outbox").param("status", "FAILED"))
                .andExpect(status().isOk())
                .andExpect(jsonPath("$[0].id").value(failedEvent.getId().toString()))
                .andExpect(jsonPath("$[0].status").value("FAILED"));

        mockMvc.perform(post("/api/v1/outbox/{id}/retry", failedEvent.getId()))
                .andExpect(status().isOk())
                .andExpect(jsonPath("$.status").value("PENDING"))
                .andExpect(jsonPath("$.retryCount").value(0));

        // Retrying a PENDING event returns 409 Conflict
        mockMvc.perform(post("/api/v1/outbox/{id}/retry", failedEvent.getId()))
                .andExpect(status().isConflict());
    }
}
