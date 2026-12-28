package com.outboxpulse;

import static org.assertj.core.api.Assertions.assertThat;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.when;

import com.outboxpulse.config.OutboxProperties;
import com.outboxpulse.domain.OutboxEventEntity;
import com.outboxpulse.domain.OutboxStatus;
import com.outboxpulse.relay.OutboxClaimService;
import com.outboxpulse.relay.OutboxRelayService;
import com.outboxpulse.repository.OutboxEventRepository;
import java.time.Instant;
import java.util.UUID;
import java.util.concurrent.CompletableFuture;
import org.apache.kafka.clients.producer.ProducerRecord;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.kafka.support.SendResult;
import org.springframework.test.context.ActiveProfiles;

@SpringBootTest(properties = {
        "outbox.max-retries=2",
        "outbox.base-backoff-seconds=1",
        "outbox.claim-lease-seconds=30"
})
@ActiveProfiles("test")
class OutboxRelayRetryTest {

    @Autowired
    private OutboxEventRepository outboxEventRepository;

    @Autowired
    private OutboxClaimService claimService;

    @Autowired
    private OutboxProperties outboxProperties;

    @BeforeEach
    void cleanUp() {
        outboxEventRepository.deleteAll();
    }

    @Test
    @SuppressWarnings("unchecked")
    void recordsBackoffAndTransitionsToFailedAfterMaxRetries() {
        KafkaTemplate<String, String> failingKafkaTemplate = mock(KafkaTemplate.class);
        var failedFuture = new CompletableFuture<SendResult<String, String>>();
        failedFuture.completeExceptionally(new RuntimeException("Kafka broker unavailable"));
        when(failingKafkaTemplate.send(any(ProducerRecord.class))).thenReturn(failedFuture);

        var relayService = new OutboxRelayService(
                claimService,
                failingKafkaTemplate,
                outboxProperties);

        var eventId = UUID.randomUUID();
        var now = Instant.now().minusSeconds(1);
        outboxEventRepository.save(OutboxEventEntity.pending(
                eventId,
                "ORDER",
                UUID.randomUUID().toString(),
                "ORDER_CREATED",
                "{\"test\":true}",
                now));

        // Attempt 1 -> stays PENDING with retryCount = 1 and future nextAttemptAt
        assertThat(relayService.relayPendingEvents()).isZero();
        var afterFirstFailure = outboxEventRepository.findById(eventId).orElseThrow();
        assertThat(afterFirstFailure.getStatus()).isEqualTo(OutboxStatus.PENDING);
        assertThat(afterFirstFailure.getRetryCount()).isEqualTo(1);
        assertThat(afterFirstFailure.getLastError()).contains("Kafka broker unavailable");
        assertThat(afterFirstFailure.getNextAttemptAt()).isAfter(now);

        // Simulate time advancing past backoff and retry -> reaches maxRetries=2 -> FAILED
        var retryProps = new OutboxProperties("orders.events", 10, 1000L, 2, 1L, 0L, 2L, false, true);
        claimService.recordFailure(eventId, "Kafka broker unavailable", Instant.now());
        var afterSecondFailure = outboxEventRepository.findById(eventId).orElseThrow();
        assertThat(afterSecondFailure.getStatus()).isEqualTo(OutboxStatus.FAILED);
        assertThat(afterSecondFailure.getRetryCount()).isEqualTo(2);
    }
}
