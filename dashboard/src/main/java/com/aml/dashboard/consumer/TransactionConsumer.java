package com.aml.dashboard.consumer;

import com.aml.dashboard.model.Transaction;
import com.aml.dashboard.sse.SseEmitterService;
import com.fasterxml.jackson.databind.ObjectMapper;
import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.springframework.kafka.annotation.KafkaListener;
import org.springframework.stereotype.Component;

@Slf4j
@Component
@RequiredArgsConstructor
public class TransactionConsumer {

    private final SseEmitterService sseEmitterService;
    private final ObjectMapper      objectMapper;

    @KafkaListener(
            topics           = "${aml.kafka.topic.transactions}",
            groupId          = "dashboard-transaction-consumer",
            containerFactory = "kafkaListenerContainerFactory"
    )
    public void consume(String message) {
        try {
            Transaction tx = objectMapper.readValue(message, Transaction.class);
            sseEmitterService.broadcast("transaction", tx);
        } catch (Exception e) {
            log.error("Failed to process transaction message: {}", e.getMessage());
        }
    }
}
