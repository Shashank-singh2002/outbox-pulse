package com.outboxpulse.config;

import org.springframework.boot.autoconfigure.condition.ConditionalOnProperty;
import org.springframework.boot.context.properties.EnableConfigurationProperties;
import org.springframework.context.annotation.Configuration;
import org.springframework.scheduling.annotation.EnableScheduling;

/**
 * Enables outbox configuration properties and background scheduling when configured.
 */
@Configuration
@EnableConfigurationProperties(OutboxProperties.class)
public class OutboxConfig {

    @Configuration
    @EnableScheduling
    @ConditionalOnProperty(name = "outbox.scheduling-enabled", havingValue = "true", matchIfMissing = true)
    static class SchedulingConfiguration {
    }
}
