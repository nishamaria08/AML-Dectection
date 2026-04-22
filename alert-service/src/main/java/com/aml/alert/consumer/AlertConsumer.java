package com.aml.alert.consumer;

import com.aml.alert.llm.LlmClient;
import com.aml.alert.llm.PromptBuilder;
import com.aml.alert.model.Alert;
import com.fasterxml.jackson.databind.ObjectMapper;
import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.kafka.annotation.KafkaListener;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.stereotype.Component;

@Slf4j
@Component
@RequiredArgsConstructor
public class AlertConsumer {

    private final PromptBuilder promptBuilder;
    private final LlmClient     llmClient;
    private final ObjectMapper  objectMapper;
    private final KafkaTemplate<String, String> kafkaTemplate;

    @Value("${aml.kafka.topic.alerts}")
    private String alertsTopic;

    @KafkaListener(
            topics           = "${aml.kafka.topic.alerts}",
            groupId          = "${spring.kafka.consumer.group-id}",
            containerFactory = "kafkaListenerContainerFactory"
    )
    public void consume(String message) {
        Alert alert;
        try {
            alert = objectMapper.readValue(message, Alert.class);
        } catch (Exception e) {
            log.error("Failed to deserialise alert message — skipping. Raw: {}", message, e);
            return;
        }

        log.info("Received alert: id={} type={} accounts={}",
                alert.getAlertId(), alert.getPatternType(), alert.getInvolvedAccounts());

        String prompt;
        try {
            prompt = promptBuilder.build(alert);
        } catch (Exception e) {
            log.error("Failed to build prompt for alert {}: {}", alert.getAlertId(), e.getMessage());
            return;
        }

        String explanation;
        try {
            explanation = llmClient.explain(prompt);
        } catch (LlmClient.LlmException e) {
            log.error("LLM call failed for alert {}: {}", alert.getAlertId(), e.getMessage());
            return;
        }

        log.warn("""

                ╔══════════════════════════════════════════════════════════════╗
                  AML ALERT — {}
                  Accounts : {}
                  Alert ID : {}
                ╠══════════════════════════════════════════════════════════════╣
                {}
                ╚══════════════════════════════════════════════════════════════╝
                """,
                alert.getPatternType(),
                alert.getInvolvedAccounts(),
                alert.getAlertId(),
                explanation.strip());

        // Publish enriched alert (with explanation) to a separate topic
        // so the dashboard can display it
        try {
            alert.setExplanation(explanation);
            String enriched = objectMapper.writeValueAsString(alert);
            kafkaTemplate.send("aml-alerts-enriched", alert.getAlertId(), enriched);
        } catch (Exception e) {
            log.error("Failed to publish enriched alert: {}", e.getMessage());
        }
    }
}