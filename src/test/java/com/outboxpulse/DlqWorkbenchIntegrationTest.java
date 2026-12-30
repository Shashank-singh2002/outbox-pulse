package com.outboxpulse;

import static org.assertj.core.api.Assertions.assertThat;
import static org.springframework.test.web.servlet.request.MockMvcRequestBuilders.get;
import static org.springframework.test.web.servlet.request.MockMvcRequestBuilders.post;
import static org.springframework.test.web.servlet.result.MockMvcResultMatchers.jsonPath;
import static org.springframework.test.web.servlet.result.MockMvcResultMatchers.status;

import com.fasterxml.jackson.databind.ObjectMapper;
import com.outboxpulse.api.dto.DeadLetterEventResponse;
import com.outboxpulse.repository.DeadLetterEventRepository;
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
class DlqWorkbenchIntegrationTest {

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
    void quarantinesAndRequeuesDlqMessageAndUpdatesStats() throws Exception {
        var simResult = mockMvc.perform(post("/api/v1/outbox/simulate/dlq"))
                .andExpect(status().isOk())
                .andExpect(jsonPath("$.status").value("QUARANTINED"))
                .andReturn();

        var dlq = objectMapper.readValue(
                simResult.getResponse().getContentAsString(),
                DeadLetterEventResponse.class);

        mockMvc.perform(get("/api/v1/dlq"))
                .andExpect(status().isOk())
                .andExpect(jsonPath("$[0].id").value(dlq.id().toString()));

        mockMvc.perform(get("/api/v1/outbox/stats"))
                .andExpect(status().isOk())
                .andExpect(jsonPath("$.quarantinedDlqEvents").value(1));

        mockMvc.perform(post("/api/v1/dlq/{id}/requeue", dlq.id()))
                .andExpect(status().isOk())
                .andExpect(jsonPath("$.status").value("PENDING"));

        // Requeuing again returns 409 Conflict
        mockMvc.perform(post("/api/v1/dlq/{id}/requeue", dlq.id()))
                .andExpect(status().isConflict());

        assertThat(outboxEventRepository.count()).isEqualTo(1);
    }
}
