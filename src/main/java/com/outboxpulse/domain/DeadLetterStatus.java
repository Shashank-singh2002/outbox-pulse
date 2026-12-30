package com.outboxpulse.domain;

/**
 * Lifecycle state of a message quarantined in {@code dead_letter_events}.
 */
public enum DeadLetterStatus {
    QUARANTINED,
    REQUEUED
}
