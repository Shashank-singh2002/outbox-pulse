package com.outboxpulse.domain;

import jakarta.persistence.Column;
import jakarta.persistence.Entity;
import jakarta.persistence.Id;
import jakarta.persistence.Table;
import java.time.Instant;
import java.util.UUID;

/**
 * Stores HTTP {@code Idempotency-Key} records for safe order creation retries.
 */
@Entity
@Table(name = "http_idempotency_keys")
public class HttpIdempotencyEntity {

    @Id
    @Column(name = "idempotency_key", nullable = false, updatable = false, length = 128)
    private String idempotencyKey;

    @Column(name = "request_hash", nullable = false, length = 64)
    private String requestHash;

    @Column(name = "order_id", nullable = false)
    private UUID orderId;

    @Column(name = "created_at", nullable = false, updatable = false)
    private Instant createdAt;

    protected HttpIdempotencyEntity() {
    }

    public static HttpIdempotencyEntity of(String idempotencyKey, String requestHash, UUID orderId, Instant createdAt) {
        var entity = new HttpIdempotencyEntity();
        entity.idempotencyKey = idempotencyKey;
        entity.requestHash = requestHash;
        entity.orderId = orderId;
        entity.createdAt = createdAt;
        return entity;
    }

    public String getIdempotencyKey() {
        return idempotencyKey;
    }

    public String getRequestHash() {
        return requestHash;
    }

    public UUID getOrderId() {
        return orderId;
    }

    public Instant getCreatedAt() {
        return createdAt;
    }
}
