package com.outboxpulse.api;

import org.springframework.http.MediaType;
import org.springframework.web.bind.annotation.GetMapping;
import org.springframework.web.bind.annotation.RequestMapping;
import org.springframework.web.bind.annotation.RestController;
import org.springframework.web.servlet.mvc.method.annotation.SseEmitter;

/**
 * Streams real-time order and outbox lifecycle events via Server-Sent Events (SSE).
 */
@RestController
@RequestMapping("/api/v1/outbox")
public class OutboxStreamController {

    private final OutboxStreamService streamService;

    public OutboxStreamController(OutboxStreamService streamService) {
        this.streamService = streamService;
    }

    @GetMapping(value = "/stream", produces = MediaType.TEXT_EVENT_STREAM_VALUE)
    public SseEmitter stream() {
        return streamService.subscribe();
    }
}
