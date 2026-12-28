package com.outboxpulse.relay;

import org.springframework.boot.autoconfigure.condition.ConditionalOnBean;
import org.springframework.boot.autoconfigure.condition.ConditionalOnProperty;
import org.springframework.scheduling.annotation.Scheduled;
import org.springframework.stereotype.Component;

/**
 * Periodically triggers {@link OutboxRelayService#relayPendingEvents()}.
 */
@Component
@ConditionalOnBean(OutboxRelayService.class)
@ConditionalOnProperty(name = "outbox.scheduling-enabled", havingValue = "true", matchIfMissing = true)
public class OutboxRelayScheduler {

    private final OutboxRelayService relayService;

    public OutboxRelayScheduler(OutboxRelayService relayService) {
        this.relayService = relayService;
    }

    @Scheduled(fixedDelayString = "${outbox.poll-interval-ms:1000}")
    public void pollAndRelay() {
        relayService.relayPendingEvents();
    }
}
