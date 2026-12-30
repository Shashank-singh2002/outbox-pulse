package com.outboxpulse.domain;

import jakarta.persistence.Column;
import jakarta.persistence.Entity;
import jakarta.persistence.EnumType;
import jakarta.persistence.Enumerated;
import jakarta.persistence.Id;
import jakarta.persistence.Table;
import java.math.BigDecimal;
import java.time.Instant;
import java.util.UUID;

/**
 * Persistent order aggregate stored in {@code orders}.
 */
@Entity
@Table(name = "orders")
public class OrderEntity {

    @Id
    @Column(name = "id", nullable = false, updatable = false)
    private UUID id;

    @Column(name = "customer_id", nullable = false, length = 100)
    private String customerId;

    @Column(name = "product_sku", nullable = false, length = 100)
    private String productSku;

    @Column(name = "quantity", nullable = false)
    private int quantity;

    @Column(name = "total_amount", nullable = false, precision = 19, scale = 2)
    private BigDecimal totalAmount;

    @Column(name = "currency", nullable = false, length = 3)
    private String currency;

    @Enumerated(EnumType.STRING)
    @Column(name = "status", nullable = false, length = 32)
    private OrderStatus status;

    @Column(name = "created_at", nullable = false, updatable = false)
    private Instant createdAt;

    @Column(name = "updated_at", nullable = false)
    private Instant updatedAt;

    protected OrderEntity() {
    }

    public static OrderEntity create(
            UUID id,
            String customerId,
            String productSku,
            int quantity,
            BigDecimal totalAmount,
            String currency,
            Instant now) {
        var order = new OrderEntity();
        order.id = id;
        order.customerId = customerId;
        order.productSku = productSku;
        order.quantity = quantity;
        order.totalAmount = totalAmount;
        order.currency = currency;
        order.status = OrderStatus.CREATED;
        order.createdAt = now;
        order.updatedAt = now;
        return order;
    }

    public UUID getId() {
        return id;
    }

    public String getCustomerId() {
        return customerId;
    }

    public String getProductSku() {
        return productSku;
    }

    public int getQuantity() {
        return quantity;
    }

    public BigDecimal getTotalAmount() {
        return totalAmount;
    }

    public String getCurrency() {
        return currency;
    }

    public OrderStatus getStatus() {
        return status;
    }

    public Instant getCreatedAt() {
        return createdAt;
    }

    public Instant getUpdatedAt() {
        return updatedAt;
    }

    /**
     * Marks the order as confirmed once its creation event has been processed.
     */
    public void markConfirmed(Instant now) {
        this.status = OrderStatus.CONFIRMED;
        this.updatedAt = now;
    }

    /**
     * Marks the order as cancelled.
     */
    public void markCancelled(Instant now) {
        this.status = OrderStatus.CANCELLED;
        this.updatedAt = now;
    }
}
