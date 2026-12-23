package com.outboxpulse;

import org.springframework.boot.SpringApplication;
import org.springframework.boot.autoconfigure.SpringBootApplication;

/**
 * Entry point for the OutboxPulse event-driven order service.
 */
@SpringBootApplication
public class OutboxPulseApplication {

    public static void main(String[] args) {
        SpringApplication.run(OutboxPulseApplication.class, args);
    }
}
