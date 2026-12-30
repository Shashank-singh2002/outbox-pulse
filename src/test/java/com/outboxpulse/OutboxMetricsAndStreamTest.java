package com.outboxpulse;

import static org.springframework.test.web.servlet.request.MockMvcRequestBuilders.get;
import static org.springframework.test.web.servlet.result.MockMvcResultMatchers.jsonPath;
import static org.springframework.test.web.servlet.result.MockMvcResultMatchers.status;

import com.outboxpulse.api.dto.CreateOrderRequest;
import com.outboxpulse.repository.HttpIdempotencyRepository;
import com.outboxpulse.repository.OrderRepository;
import com.outboxpulse.repository.OutboxEventRepository;
import com.outboxpulse.repository.ProcessedEventRepository;
import com.outboxpulse.service.OrderService;
import java.math.BigDecimal;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.autoconfigure.web.servlet.AutoConfigureMockMvc;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.test.context.ActiveProfiles;
import org.springframework.test.web.servlet.MockMvc;

@SpringBootTest
@AutoConfigureMockMvc
@ActiveProfiles("test")
class OutboxMetricsAndStreamTest {

    @Autowired
    private MockMvc mockMvc;

    @Autowired
    private OrderService orderService;

    @Autowired
    private HttpIdempotencyRepository httpIdempotencyRepository;

    @Autowired
    private ProcessedEventRepository processedEventRepository;

    @Autowired
    private OutboxEventRepository outboxEventRepository;

    @Autowired
    private OrderRepository orderRepository;

    @BeforeEach
    void cleanUp() {
        httpIdempotencyRepository.deleteAll();
        processedEventRepository.deleteAll();
        outboxEventRepository.deleteAll();
        orderRepository.deleteAll();
    }

    @Test
    void exposesCustomMicrometerOutboxGauges() throws Exception {
        orderService.createOrder(new CreateOrderRequest(
                "cust-metric-1",
                "SKU-METRIC-01",
                1,
                new BigDecimal("49.00"),
                "USD"));

        mockMvc.perform(get("/actuator/metrics/outbox.orders.total"))
                .andExpect(status().isOk())
                .andExpect(jsonPath("$.measurements[0].value").value(1.0));

        mockMvc.perform(get("/actuator/metrics/outbox.events.pending"))
                .andExpect(status().isOk())
                .andExpect(jsonPath("$.measurements[0].value").value(1.0));
    }

    @Test
    void opensSseStreamEndpoint() throws Exception {
        mockMvc.perform(get("/api/v1/outbox/stream"))
                .andExpect(status().isOk());
    }
}
