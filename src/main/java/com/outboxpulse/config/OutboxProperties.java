package com.outboxpulse.config;

import org.springframework.boot.context.properties.ConfigurationProperties;

/**
 * Configuration properties controlling transactional outbox polling and Kafka relay behavior.
 */
@ConfigurationProperties(prefix = "outbox")
public record OutboxProperties(
        String topic,
        int batchSize,
        long pollIntervalMs,
        int maxRetries,
        long baseBackoffSeconds,
        long claimLeaseSeconds,
        long sendTimeoutSeconds,
        boolean schedulingEnabled,
        boolean relayEnabled) {

    public OutboxProperties {
        if (topic == null || topic.isBlank()) {
            topic = "orders.events";
        }
        if (batchSize <= 0) {
            batchSize = 20;
        }
        if (pollIntervalMs <= 0) {
            pollIntervalMs = 1000L;
        }
        if (maxRetries <= 0) {
            maxRetries = 5;
        }
        if (baseBackoffSeconds <= 0) {
            baseBackoffSeconds = 2L;
        }
        if (claimLeaseSeconds <= 0) {
            claimLeaseSeconds = 30L;
        }
        if (sendTimeoutSeconds <= 0) {
            sendTimeoutSeconds = 5L;
        }
    }
}
