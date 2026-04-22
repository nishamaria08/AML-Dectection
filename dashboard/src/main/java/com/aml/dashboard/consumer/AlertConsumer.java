package com.aml.dashboard.consumer;

import com.aml.dashboard.model.Alert;
import com.aml.dashboard.sse.SseEmitterService;
import com.fasterxml.jackson.databind.ObjectMapper;
import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.springframework.kafka.annotation.KafkaListener;
import org.springframework.stereotype.Component;

@Slf4j
@Component
@RequiredArgsConstructor
public class AlertConsumer {

    private final SseEmitterService sseEmitterService;
    private final ObjectMapper      objectMapper;

    @KafkaListener(
            topics           = "aml-alerts-enriched",
            groupId          = "dashboard-alert-consumer",
            containerFactory = "kafkaListenerContainerFactory"
    )
    public void consume(String message) {
        try {
            Alert alert = objectMapper.readValue(message, Alert.class);
            sseEmitterService.broadcast("alert", alert);
            log.info("Forwarded alert to dashboard: {} {}", alert.getPatternType(), alert.getAlertId());
        } catch (Exception e) {
            log.error("Failed to process alert message: {}", e.getMessage());
        }
    }
}
