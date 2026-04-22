package com.aml.producer.model;

import com.fasterxml.jackson.annotation.JsonFormat;
import lombok.AllArgsConstructor;
import lombok.Builder;
import lombok.Data;
import lombok.NoArgsConstructor;

import java.time.Instant;

/**
 * Represents a single financial transaction event published to the Kafka
 * {@code transactions} topic. Immutable after construction — downstream
 * consumers treat this as a read-only event record.
 */
@Data
@Builder
@NoArgsConstructor
@AllArgsConstructor
public class Transaction {

    /** Globally unique identifier for this transaction. */
    private String transactionId;

    /** Account ID of the sending party. */
    private String sourceAccount;

    /** Account ID of the receiving party. */
    private String destinationAccount;

    /** Transfer amount in the nominated currency. */
    private double amount;

    /** ISO 4217 currency code, e.g. {@code GBP}. */
    private String currency;

    /**
     * Wall-clock timestamp of the transaction in epoch milliseconds.
     * Using epoch millis keeps the model serialisation-friendly across
     * Kafka, Flink, and Neo4j without timezone ambiguity.
     */
    private long timestampMs;

    /**
     * Optional tag injected by the pattern simulator so that integration
     * tests and dashboards can distinguish synthetic pattern legs from
     * background noise. {@code null} for organic traffic.
     */
    private String patternTag;

    /** Convenience factory that stamps the current wall clock time. */
    public static Transaction of(String id,
                                 String src,
                                 String dst,
                                 double amount,
                                 String currency) {
        return Transaction.builder()
                .transactionId(id)
                .sourceAccount(src)
                .destinationAccount(dst)
                .amount(amount)
                .currency(currency)
                .timestampMs(Instant.now().toEpochMilli())
                .build();
    }
}
