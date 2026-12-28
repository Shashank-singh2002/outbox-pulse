package com.outboxpulse.service;

import java.util.UUID;

/**
 * Raised when an order cannot be found by its identifier.
 */
public class OrderNotFoundException extends RuntimeException {

    public OrderNotFoundException(UUID orderId) {
        super("Order not found: " + orderId);
    }
}
