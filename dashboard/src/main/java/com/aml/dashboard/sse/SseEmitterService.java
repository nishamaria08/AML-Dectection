package com.aml.dashboard.sse;

import com.fasterxml.jackson.databind.ObjectMapper;
import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.springframework.stereotype.Service;
import org.springframework.web.servlet.mvc.method.annotation.SseEmitter;

import java.util.List;
import java.util.concurrent.CopyOnWriteArrayList;

/**
 * Manages active Server-Sent Event connections and broadcasts events
 * to all connected browsers.
 *
 * <p>{@link CopyOnWriteArrayList} is used because emitters are added
 * on HTTP request threads and removed on Kafka consumer threads — we
 * need thread-safe iteration without blocking.
 */
@Slf4j
@Service
@RequiredArgsConstructor
public class SseEmitterService {

    private final ObjectMapper objectMapper;

    private final List<SseEmitter> emitters = new CopyOnWriteArrayList<>();

    /**
     * Registers a new browser connection. The emitter times out after
     * 5 minutes of inactivity; the browser reconnects automatically via
     * the EventSource API's built-in retry mechanism.
     */
    public SseEmitter register() {
        SseEmitter emitter = new SseEmitter(5 * 60 * 1000L);
        emitters.add(emitter);

        emitter.onCompletion(() -> emitters.remove(emitter));
        emitter.onTimeout(()    -> emitters.remove(emitter));
        emitter.onError(e     -> emitters.remove(emitter));

        log.debug("SSE client connected. Active connections: {}", emitters.size());
        return emitter;
    }

    /**
     * Broadcasts a typed event to all connected browsers.
     *
     * @param eventType the SSE event name (e.g. {@code "transaction"}, {@code "alert"})
     * @param payload   the object to serialise as the event data
     */
    public void broadcast(String eventType, Object payload) {
        if (emitters.isEmpty()) return;

        String json;
        try {
            json = objectMapper.writeValueAsString(payload);
        } catch (Exception e) {
            log.error("Failed to serialise SSE payload for event type {}: {}", eventType, e.getMessage());
            return;
        }

        List<SseEmitter> dead = new CopyOnWriteArrayList<>();

        for (SseEmitter emitter : emitters) {
            try {
                emitter.send(SseEmitter.event()
                        .name(eventType)
                        .data(json));
            } catch (Exception e) {
                dead.add(emitter);
            }
        }

        emitters.removeAll(dead);
    }
}
