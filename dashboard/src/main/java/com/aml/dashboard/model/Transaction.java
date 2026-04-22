package com.aml.dashboard.model;

import com.fasterxml.jackson.annotation.JsonIgnoreProperties;

@JsonIgnoreProperties(ignoreUnknown = true)
public class Transaction {

    private String transactionId;
    private String sourceAccount;
    private String destinationAccount;
    private double amount;
    private String currency;
    private long   timestampMs;
    private String patternTag;

    public Transaction() {}

    public String getTransactionId()      { return transactionId; }
    public String getSourceAccount()      { return sourceAccount; }
    public String getDestinationAccount() { return destinationAccount; }
    public double getAmount()             { return amount; }
    public String getCurrency()           { return currency; }
    public long   getTimestampMs()        { return timestampMs; }
    public String getPatternTag()         { return patternTag; }

    public void setTransactionId(String v)      { this.transactionId = v; }
    public void setSourceAccount(String v)      { this.sourceAccount = v; }
    public void setDestinationAccount(String v) { this.destinationAccount = v; }
    public void setAmount(double v)             { this.amount = v; }
    public void setCurrency(String v)           { this.currency = v; }
    public void setTimestampMs(long v)          { this.timestampMs = v; }
    public void setPatternTag(String v)         { this.patternTag = v; }
}