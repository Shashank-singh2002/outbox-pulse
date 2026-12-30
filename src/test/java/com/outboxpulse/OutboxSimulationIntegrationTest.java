package com.outboxpulse;

import static org.assertj.core.api.Assertions.assertThat;
import static org.springframework.test.web.servlet.request.MockMvcRequestBuilders.post;
import static org.springframework.test.web.servlet.result.MockMvcResultMatchers.jsonPath;
import static org.springframework.test.web.servlet.result.MockMvcResultMatchers.status;

import com.outboxpulse.repository.HttpIdempotencyRepository;
import com.outboxpulse.repository.OrderRepository;
import com.outboxpulse.repository.OutboxEventRepository;
import com.outboxpulse.repository.ProcessedEventRepository;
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
class OutboxSimulationIntegrationTest {

    @Autowired
    private MockMvc mockMvc;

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
    void happyPathSimulationConfirmsOrderAndSkipsDuplicate() throws Exception {
        mockMvc.perform(post("/api/v1/outbox/simulate/happy-path"))
                .andExpect(status().isOk())
                .andExpect(jsonPath("$.orderStatus").value("CONFIRMED"))
                .andExpect(jsonPath("$.outboxStatus").value("PUBLISHED"))
                .andExpect(jsonPath("$.firstDeliveryProcessed").value(true))
                .andExpect(jsonPath("$.duplicateSafelySkipped").value(true));

        assertThat(orderRepository.count()).isEqualTo(1);
        assertThat(processedEventRepository.count()).isEqualTo(1);
    }

    @Test
    void failureSimulationMarksOutboxEventFailed() throws Exception {
        mockMvc.perform(post("/api/v1/outbox/simulate/failure"))
                .andExpect(status().isOk())
                .andExpect(jsonPath("$.orderStatus").value("CREATED"))
                .andExpect(jsonPath("$.outboxStatus").value("FAILED"));

        assertThat(orderRepository.count()).isEqualTo(1);
        assertThat(processedEventRepository.count()).isZero();
    }
}
