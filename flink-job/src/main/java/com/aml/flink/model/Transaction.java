package com.aml.flink.model;

import com.fasterxml.jackson.annotation.JsonIgnoreProperties;

/**
 * Deserialized representation of a transaction event consumed from the
 * Kafka {@code transactions} topic.
 *
 * <p>Field names must exactly match those produced by the producer's
 * {@code Transaction} model so Jackson can deserialise without explicit
 * property mapping.
 *
 * <p>{@code @JsonIgnoreProperties(ignoreUnknown = true)} ensures forward
 * compatibility — if the producer adds new fields this consumer will not
 * fail.
 */
@JsonIgnoreProperties(ignoreUnknown = true)
public class Transaction {

    private String transactionId;
    private String sourceAccount;
    private String destinationAccount;
    private double amount;
    private String currency;
    private long timestampMs;
    private String patternTag;

    public Transaction() {}

    public String getTransactionId()      { return transactionId; }
    public String getSourceAccount()      { return sourceAccount; }
    public String getDestinationAccount() { return destinationAccount; }
    public double getAmount()             { return amount; }
    public String getCurrency()           { return currency; }
    public long   getTimestampMs()        { return timestampMs; }
    public String getPatternTag()         { return patternTag; }

    public void setTransactionId(String transactionId)           { this.transactionId = transactionId; }
    public void setSourceAccount(String sourceAccount)           { this.sourceAccount = sourceAccount; }
    public void setDestinationAccount(String destinationAccount) { this.destinationAccount = destinationAccount; }
    public void setAmount(double amount)                         { this.amount = amount; }
    public void setCurrency(String currency)                     { this.currency = currency; }
    public void setTimestampMs(long timestampMs)                 { this.timestampMs = timestampMs; }
    public void setPatternTag(String patternTag)                 { this.patternTag = patternTag; }

    @Override
    public String toString() {
        return String.format("Transaction{id=%s, %s→%s, £%.2f}",
                transactionId, sourceAccount, destinationAccount, amount);
    }
}
