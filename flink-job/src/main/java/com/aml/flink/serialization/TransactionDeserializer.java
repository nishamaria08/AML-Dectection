package com.aml.flink.serialization;

import com.aml.flink.model.Transaction;
import com.fasterxml.jackson.databind.ObjectMapper;
import org.apache.flink.api.common.serialization.DeserializationSchema;
import org.apache.flink.api.common.typeinfo.TypeInformation;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.io.IOException;

/**
 * Deserialises raw Kafka message bytes into {@link Transaction} objects
 * using Jackson JSON parsing.
 *
 * <p>The {@link ObjectMapper} is initialised in {@link #open} rather than
 * at construction time to satisfy Flink's serialisation model — the
 * schema instance itself is serialised and shipped to TaskManagers, so
 * it must not hold references to non-serialisable objects at rest.
 */
public class TransactionDeserializer implements DeserializationSchema<Transaction> {

    private static final Logger log = LoggerFactory.getLogger(TransactionDeserializer.class);

    private transient ObjectMapper objectMapper;

    @Override
    public void open(InitializationContext context) {
        objectMapper = new ObjectMapper();
    }

    @Override
    public Transaction deserialize(byte[] message) throws IOException {
        try {
            return objectMapper.readValue(message, Transaction.class);
        } catch (IOException e) {
            // Log and return null; Flink will filter nulls if configured with
            // a null-filtering map, otherwise the pipeline receives the bad record.
            // For a PoC, logging and skipping is the pragmatic choice.
            log.warn("Failed to deserialise transaction message: {}",
                    new String(message), e);
            return null;
        }
    }

    @Override
    public boolean isEndOfStream(Transaction nextElement) {
        // This is a live stream with no logical end
        return false;
    }

    @Override
    public TypeInformation<Transaction> getProducedType() {
        return TypeInformation.of(Transaction.class);
    }
}
