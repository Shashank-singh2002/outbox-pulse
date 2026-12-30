package com.outboxpulse.api.dto;

/**
 * Aggregated counts of orders, outbox delivery states, DLQ quarantine, and average relay latency.
 */
public record OutboxStatsResponse(
        long totalOrders,
        long pendingEvents,
        long publishedEvents,
        long failedEvents,
        long processedEvents,
        long quarantinedDlqEvents,
        double avgRelayLatencyMs) {
}
