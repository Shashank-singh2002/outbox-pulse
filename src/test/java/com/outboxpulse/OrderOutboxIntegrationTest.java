package com.outboxpulse;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.Mockito.doThrow;
import static org.springframework.test.web.servlet.request.MockMvcRequestBuilders.get;
import static org.springframework.test.web.servlet.request.MockMvcRequestBuilders.post;
import static org.springframework.test.web.servlet.result.MockMvcResultMatchers.header;
import static org.springframework.test.web.servlet.result.MockMvcResultMatchers.jsonPath;
import static org.springframework.test.web.servlet.result.MockMvcResultMatchers.status;

import com.fasterxml.jackson.databind.ObjectMapper;
import com.outboxpulse.api.dto.CreateOrderRequest;
import com.outboxpulse.api.dto.OrderResponse;
import com.outboxpulse.domain.OutboxStatus;
import com.outboxpulse.event.OrderCreatedEvent;
import com.outboxpulse.repository.OrderRepository;
import com.outboxpulse.repository.OutboxEventRepository;
import com.outboxpulse.service.OrderService;
import java.math.BigDecimal;
import java.util.UUID;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.autoconfigure.web.servlet.AutoConfigureMockMvc;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.http.MediaType;
import org.springframework.test.context.ActiveProfiles;
import org.springframework.test.context.bean.override.mockito.MockitoSpyBean;
import org.springframework.test.web.servlet.MockMvc;

@SpringBootTest
@AutoConfigureMockMvc
@ActiveProfiles("test")
class OrderOutboxIntegrationTest {

    @Autowired
    private MockMvc mockMvc;

    @Autowired
    private ObjectMapper objectMapper;

    @Autowired
    private OrderRepository orderRepository;

    @MockitoSpyBean
    private OutboxEventRepository outboxEventRepository;

    @Autowired
    private OrderService orderService;

    @BeforeEach
    void cleanUp() {
        outboxEventRepository.deleteAll();
        orderRepository.deleteAll();
    }

    @Test
    void createOrderPersistsOrderAndOutboxEventAtomically() throws Exception {
        var request = new CreateOrderRequest(
                "cust-101",
                "SKU-LAPTOP-01",
                2,
                new BigDecimal("2499.98"),
                "USD");

        var createResult = mockMvc.perform(post("/api/v1/orders")
                        .contentType(MediaType.APPLICATION_JSON)
                        .content(objectMapper.writeValueAsString(request)))
                .andExpect(status().isCreated())
                .andExpect(header().exists("Location"))
                .andExpect(jsonPath("$.customerId").value("cust-101"))
                .andExpect(jsonPath("$.productSku").value("SKU-LAPTOP-01"))
                .andExpect(jsonPath("$.quantity").value(2))
                .andExpect(jsonPath("$.totalAmount").value(2499.98))
                .andExpect(jsonPath("$.currency").value("USD"))
                .andExpect(jsonPath("$.status").value("CREATED"))
                .andReturn();

        var created = objectMapper.readValue(
                createResult.getResponse().getContentAsString(),
                OrderResponse.class);

        mockMvc.perform(get("/api/v1/orders/{id}", created.id()))
                .andExpect(status().isOk())
                .andExpect(jsonPath("$.id").value(created.id().toString()))
                .andExpect(jsonPath("$.customerId").value("cust-101"));

        var outboxEvents = outboxEventRepository.findByAggregateIdOrderByCreatedAtAsc(created.id().toString());
        assertThat(outboxEvents).hasSize(1);

        var outboxEvent = outboxEvents.getFirst();
        assertThat(outboxEvent.getAggregateType()).isEqualTo(OrderService.AGGREGATE_TYPE_ORDER);
        assertThat(outboxEvent.getEventType()).isEqualTo(OrderService.EVENT_TYPE_ORDER_CREATED);
        assertThat(outboxEvent.getStatus()).isEqualTo(OutboxStatus.PENDING);
        assertThat(outboxEvent.getRetryCount()).isZero();

        var payloadEvent = objectMapper.readValue(outboxEvent.getPayload(), OrderCreatedEvent.class);
        assertThat(payloadEvent.eventId()).isEqualTo(outboxEvent.getId());
        assertThat(payloadEvent.orderId()).isEqualTo(created.id());
        assertThat(payloadEvent.customerId()).isEqualTo("cust-101");
        assertThat(payloadEvent.totalAmount()).isEqualByComparingTo("2499.98");
    }

    @Test
    void createOrderReturnsBadRequestOnValidationFailure() throws Exception {
        var invalidJson = """
                {
                  "customerId": "",
                  "productSku": "SKU-1",
                  "quantity": 0,
                  "totalAmount": -5,
                  "currency": "usd"
                }
                """;

        mockMvc.perform(post("/api/v1/orders")
                        .contentType(MediaType.APPLICATION_JSON)
                        .content(invalidJson))
                .andExpect(status().isBadRequest())
                .andExpect(jsonPath("$.title").value("Validation Error"))
                .andExpect(jsonPath("$.errors.customerId").exists())
                .andExpect(jsonPath("$.errors.quantity").exists())
                .andExpect(jsonPath("$.errors.currency").exists());
    }

    @Test
    void getOrderReturnsNotFoundForUnknownId() throws Exception {
        var unknownId = UUID.randomUUID();

        mockMvc.perform(get("/api/v1/orders/{id}", unknownId))
                .andExpect(status().isNotFound())
                .andExpect(jsonPath("$.title").value("Order Not Found"));
    }

    @Test
    void orderIsRolledBackWhenOutboxPersistenceFails() {
        doThrow(new RuntimeException("Simulated outbox DB failure"))
                .when(outboxEventRepository)
                .save(any());

        var request = new CreateOrderRequest(
                "cust-rollback",
                "SKU-ROLLBACK",
                1,
                new BigDecimal("49.99"),
                "USD");

        assertThatThrownBy(() -> orderService.createOrder(request))
                .isInstanceOf(RuntimeException.class)
                .hasMessageContaining("Simulated outbox DB failure");

        assertThat(orderRepository.count()).isZero();
    }
}
