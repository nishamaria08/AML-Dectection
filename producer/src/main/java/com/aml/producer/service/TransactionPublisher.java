package com.aml.producer.service;

import com.aml.producer.model.Transaction;
import com.fasterxml.jackson.core.JsonProcessingException;
import com.fasterxml.jackson.databind.ObjectMapper;
import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.stereotype.Service;

/**
 * Thin publishing facade over {@link KafkaTemplate}.
 *
 * <p>Serialises {@link Transaction} to JSON and sends it to the
 * {@code transactions} topic, keyed by {@code sourceAccount} so that
 * all transactions from the same origin land on the same partition —
 * preserving per-account ordering for the Flink consumer.
 */
@Slf4j
@Service
@RequiredArgsConstructor
public class TransactionPublisher {

    private final KafkaTemplate<String, String> kafkaTemplate;
    private final ObjectMapper objectMapper;

    @Value("${aml.kafka.topic.transactions}")
    private String topic;

    /**
     * Publishes a single transaction event.
     *
     * @param transaction the event to publish; must not be {@code null}
     */
    public void publish(Transaction transaction) {
        try {
            String payload = objectMapper.writeValueAsString(transaction);
            kafkaTemplate.send(topic, transaction.getSourceAccount(), payload)
                    .whenComplete((result, ex) -> {
                        if (ex != null) {
                            log.error("Failed to publish transaction {}: {}",
                                    transaction.getTransactionId(), ex.getMessage());
                        } else {
                            log.debug("Published {} → {} £{} [{}]",
                                    transaction.getSourceAccount(),
                                    transaction.getDestinationAccount(),
                                    transaction.getAmount(),
                                    transaction.getPatternTag() != null
                                            ? transaction.getPatternTag()
                                            : "organic");
                        }
                    });
        } catch (JsonProcessingException e) {
            log.error("Serialisation failure for transaction {}: {}",
                    transaction.getTransactionId(), e.getMessage());
        }
    }
}
