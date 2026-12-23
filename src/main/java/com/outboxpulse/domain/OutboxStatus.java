package com.outboxpulse.domain;

/**
 * Delivery state of an outbox event awaiting or completing relay to Kafka.
 */
public enum OutboxStatus {
    PENDING,
    PUBLISHED,
    FAILED
}
