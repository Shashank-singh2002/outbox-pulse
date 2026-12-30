package com.outboxpulse;

import static org.hamcrest.Matchers.notNullValue;
import static org.springframework.test.web.servlet.request.MockMvcRequestBuilders.get;
import static org.springframework.test.web.servlet.request.MockMvcRequestBuilders.post;
import static org.springframework.test.web.servlet.result.MockMvcResultMatchers.header;
import static org.springframework.test.web.servlet.result.MockMvcResultMatchers.jsonPath;
import static org.springframework.test.web.servlet.result.MockMvcResultMatchers.status;

import com.fasterxml.jackson.databind.ObjectMapper;
import com.outboxpulse.api.OutboxSimulationController.SimulationResult;
import com.outboxpulse.config.CorrelationIdFilter;
import com.outboxpulse.repository.DeadLetterEventRepository;
import com.outboxpulse.repository.HttpIdempotencyRepository;
import com.outboxpulse.repository.OrderRepository;
import com.outboxpulse.repository.OutboxEventRepository;
import com.outboxpulse.repository.ProcessedEventRepository;
import java.util.UUID;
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
class CorrelationIdAndTimelineTest {

    @Autowired
    private MockMvc mockMvc;

    @Autowired
    private ObjectMapper objectMapper;

    @Autowired
    private DeadLetterEventRepository deadLetterEventRepository;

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
        deadLetterEventRepository.deleteAll();
        httpIdempotencyRepository.deleteAll();
        processedEventRepository.deleteAll();
        outboxEventRepository.deleteAll();
        orderRepository.deleteAll();
    }

    @Test
    void echoesCustomAndGeneratedCorrelationIdsAndReturnsOrderTimeline() throws Exception {
        mockMvc.perform(get("/api/v1/health").header(CorrelationIdFilter.HEADER_NAME, "trace-abc-123"))
                .andExpect(status().isOk())
                .andExpect(header().string(CorrelationIdFilter.HEADER_NAME, "trace-abc-123"));

        var simResult = mockMvc.perform(post("/api/v1/outbox/simulate/happy-path"))
                .andExpect(status().isOk())
                .andExpect(header().string(CorrelationIdFilter.HEADER_NAME, notNullValue()))
                .andReturn();

        var sim = objectMapper.readValue(
                simResult.getResponse().getContentAsString(),
                SimulationResult.class);

        mockMvc.perform(get("/api/v1/orders/{id}/timeline", sim.orderId()))
                .andExpect(status().isOk())
                .andExpect(jsonPath("$.order.id").value(sim.orderId().toString()))
                .andExpect(jsonPath("$.order.status").value("CONFIRMED"))
                .andExpect(jsonPath("$.outboxEvents.length()").value(1))
                .andExpect(jsonPath("$.outboxEvents[0].status").value("PUBLISHED"))
                .andExpect(jsonPath("$.processedEvents.length()").value(1));

        mockMvc.perform(get("/api/v1/orders/{id}/timeline", UUID.randomUUID()))
                .andExpect(status().isNotFound());
    }
}
