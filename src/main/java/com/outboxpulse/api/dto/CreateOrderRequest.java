package com.outboxpulse.api.dto;

import jakarta.validation.constraints.DecimalMin;
import jakarta.validation.constraints.NotBlank;
import jakarta.validation.constraints.NotNull;
import jakarta.validation.constraints.Pattern;
import jakarta.validation.constraints.Positive;
import jakarta.validation.constraints.Size;
import java.math.BigDecimal;

/**
 * Request payload to create a new customer order.
 */
public record CreateOrderRequest(
        @NotBlank @Size(max = 100) String customerId,
        @NotBlank @Size(max = 100) String productSku,
        @Positive int quantity,
        @NotNull @DecimalMin("0.01") BigDecimal totalAmount,
        @NotBlank @Pattern(regexp = "^[A-Z]{3}$", message = "currency must be a 3-letter ISO code") String currency) {
}
