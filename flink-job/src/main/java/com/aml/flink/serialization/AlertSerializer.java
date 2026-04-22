package com.aml.flink.serialization;

import com.aml.flink.model.Alert;
import com.fasterxml.jackson.core.JsonProcessingException;
import com.fasterxml.jackson.databind.ObjectMapper;
import org.apache.flink.api.common.serialization.SerializationSchema;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/**
 * Serialises {@link Alert} objects to UTF-8 JSON bytes for publication
 * to the Kafka {@code aml-alerts} topic.
 *
 * <p>As with {@link TransactionDeserializer}, the {@link ObjectMapper}
 * is initialised in {@link #open} to keep the schema itself serialisable
 * by Flink's distribution mechanism.
 */
public class AlertSerializer implements SerializationSchema<Alert> {

    private static final Logger log = LoggerFactory.getLogger(AlertSerializer.class);

    private transient ObjectMapper objectMapper;

    @Override
    public void open(InitializationContext context) {
        objectMapper = new ObjectMapper();
    }

    @Override
    public byte[] serialize(Alert alert) {
        try {
            return objectMapper.writeValueAsBytes(alert);
        } catch (JsonProcessingException e) {
            log.error("Failed to serialise alert {}: {}", alert.getAlertId(), e.getMessage());
            // Returning an empty byte array rather than throwing prevents the
            // pipeline from dying on a serialisation edge case.
            return new byte[0];
        }
    }
}
