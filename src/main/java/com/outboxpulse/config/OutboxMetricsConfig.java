package com.outboxpulse.config;

import com.outboxpulse.domain.OutboxStatus;
import com.outboxpulse.repository.OrderRepository;
import com.outboxpulse.repository.OutboxEventRepository;
import com.outboxpulse.repository.ProcessedEventRepository;
import io.micrometer.core.instrument.Gauge;
import io.micrometer.core.instrument.MeterRegistry;
import org.springframework.context.annotation.Configuration;

/**
 * Registers custom Micrometer gauges for orders, outbox delivery states, and processed events.
 */
@Configuration
public class OutboxMetricsConfig {

    public OutboxMetricsConfig(
            MeterRegistry registry,
            OrderRepository orderRepository,
            OutboxEventRepository outboxEventRepository,
            ProcessedEventRepository processedEventRepository) {
        Gauge.builder("outbox.orders.total", orderRepository, OrderRepository::count)
                .description("Total number of orders")
                .register(registry);
        Gauge.builder("outbox.events.pending", outboxEventRepository, r -> r.countByStatus(OutboxStatus.PENDING))
                .description("Pending outbox events awaiting Kafka relay")
                .register(registry);
        Gauge.builder("outbox.events.published", outboxEventRepository, r -> r.countByStatus(OutboxStatus.PUBLISHED))
                .description("Outbox events successfully published to Kafka")
                .register(registry);
        Gauge.builder("outbox.events.failed", outboxEventRepository, r -> r.countByStatus(OutboxStatus.FAILED))
                .description("Outbox events that exhausted retries")
                .register(registry);
        Gauge.builder("outbox.processed.events", processedEventRepository, ProcessedEventRepository::count)
                .description("Idempotently processed Kafka events")
                .register(registry);
    }
}
