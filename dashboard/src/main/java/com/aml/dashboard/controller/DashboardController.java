package com.aml.dashboard.controller;

import com.aml.dashboard.sse.SseEmitterService;
import lombok.RequiredArgsConstructor;
import org.springframework.web.bind.annotation.CrossOrigin;
import org.springframework.web.bind.annotation.GetMapping;
import org.springframework.web.bind.annotation.RestController;
import org.springframework.web.servlet.mvc.method.annotation.SseEmitter;

/**
 * Exposes the Server-Sent Events stream that the browser dashboard
 * subscribes to. Static HTML is served from {@code resources/static/index.html}
 * automatically by Spring Boot's resource handler — no explicit mapping needed.
 */
@RestController
@RequiredArgsConstructor
public class DashboardController {

    private final SseEmitterService sseEmitterService;

    /**
     * Browser connects here once and receives a continuous stream of
     * {@code transaction} and {@code alert} events as they arrive from Kafka.
     */
    @CrossOrigin
    @GetMapping("/api/stream")
    public SseEmitter stream() {
        return sseEmitterService.register();
    }
}
