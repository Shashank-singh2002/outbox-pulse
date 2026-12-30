package com.outboxpulse.api;

import com.outboxpulse.config.OutboxProperties;
import java.util.List;
import org.springframework.boot.SpringBootVersion;
import org.springframework.http.ResponseEntity;
import org.springframework.web.bind.annotation.GetMapping;
import org.springframework.web.bind.annotation.RequestMapping;
import org.springframework.web.bind.annotation.RestController;

/**
 * Exposes live runtime configuration and architectural guarantees of OutboxPulse.
 */
@RestController
@RequestMapping("/api/v1/system")
public class SystemArchitectureController {

    private final OutboxProperties properties;

    public SystemArchitectureController(OutboxProperties properties) {
        this.properties = properties;
    }

    @GetMapping("/architecture")
    public ResponseEntity<ArchitectureSummary> getArchitecture() {
        return ResponseEntity.ok(new ArchitectureSummary(
                "OutboxPulse",
                Runtime.version().toString(),
                SpringBootVersion.getVersion(),
                properties.topic(),
                properties.dlqTopic(),
                properties.batchSize(),
                properties.maxRetries(),
                properties.relayEnabled(),
                properties.consumerEnabled(),
                List.of(
                        "Atomic PostgreSQL persistence (orders + outbox_events + http_idempotency_keys)",
                        "Concurrency-safe relay polling with FOR UPDATE SKIP LOCKED + lease",
                        "Idempotent Kafka consumer backed by processed_events PK deduplication",
                        "Persistent Dead-Letter Queue (dead_letter_events) with 1-click requeue",
                        "Real-time SSE activity stream + Micrometer gauges + X-Correlation-Id tracing"
                )));
    }

    public record ArchitectureSummary(
            String service,
            String javaVersion,
            String springBootVersion,
            String kafkaTopic,
            String dlqTopic,
            int relayBatchSize,
            int maxRetries,
            boolean relayEnabled,
            boolean consumerEnabled,
            List<String> guarantees) {
    }
}
