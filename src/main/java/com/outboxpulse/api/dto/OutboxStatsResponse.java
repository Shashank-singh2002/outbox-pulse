package com.outboxpulse.api.dto;

/**
 * Aggregated counts of orders, outbox delivery states, and idempotently processed events.
 */
public record OutboxStatsResponse(
        long totalOrders,
        long pendingEvents,
        long publishedEvents,
        long failedEvents,
        long processedEvents) {
}
