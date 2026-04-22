package com.aml.flink.model;

import com.fasterxml.jackson.annotation.JsonIgnoreProperties;

import java.util.List;

/**
 * Represents a confirmed AML pattern detection event.
 *
 * <p>This is the payload published to the Kafka {@code aml-alerts} topic.
 * It is designed to carry enough structured context that the downstream
 * alert service can build a rich LLM prompt without querying Neo4j again.
 *
 * <p>Fields are intentionally flat and serialisation-friendly — no nested
 * objects that could complicate JSON handling across services.
 */
@JsonIgnoreProperties(ignoreUnknown = true)
public class Alert {

    /** Unique identifier for this alert instance. */
    private String alertId;

    /**
     * The pattern that was detected. One of:
     * {@code CIRCULAR_FLOW}, {@code FAN_OUT_FAN_IN}, {@code RAPID_CHAIN}.
     */
    private String patternType;

    /**
     * Ordered list of account IDs involved in the pattern, in the order
     * they appear in the detected path. For circular flow: A, B, C, A.
     * For fan-out/fan-in: origin, mules..., destination.
     * For rapid chain: first account through to last.
     */
    private List<String> involvedAccounts;

    /**
     * Transfer amounts corresponding to each hop in {@link #involvedAccounts},
     * indexed such that {@code amounts[i]} is the amount sent from
     * {@code involvedAccounts[i]} to {@code involvedAccounts[i+1]}.
     */
    private List<Double> amounts;

    /** Wall-clock time at which the pattern was detected, epoch milliseconds. */
    private long detectedAtMs;

    /** The transaction that completed (triggered) the pattern. */
    private String triggeringTransactionId;

    /**
     * Duration of the time window in which the pattern occurred, in milliseconds.
     * Useful context for the compliance officer — a cycle completed in 12 seconds
     * is more alarming than one spread over 4 minutes.
     */
    private long windowDurationMs;

    /** Currency of the transactions in this pattern. */
    private String currency;

    public Alert() {}

    // ---------------------------------------------------------------
    // Builder-style factory method for readability at call sites
    // ---------------------------------------------------------------

    public static Alert of(String alertId,
                           String patternType,
                           List<String> involvedAccounts,
                           List<Double> amounts,
                           String triggeringTransactionId,
                           long windowDurationMs,
                           String currency) {
        Alert a = new Alert();
        a.alertId                  = alertId;
        a.patternType              = patternType;
        a.involvedAccounts         = involvedAccounts;
        a.amounts                  = amounts;
        a.detectedAtMs             = System.currentTimeMillis();
        a.triggeringTransactionId  = triggeringTransactionId;
        a.windowDurationMs         = windowDurationMs;
        a.currency                 = currency;
        return a;
    }

    // ---------------------------------------------------------------
    // Accessors
    // ---------------------------------------------------------------

    public String       getAlertId()                  { return alertId; }
    public String       getPatternType()              { return patternType; }
    public List<String> getInvolvedAccounts()         { return involvedAccounts; }
    public List<Double> getAmounts()                  { return amounts; }
    public long         getDetectedAtMs()             { return detectedAtMs; }
    public String       getTriggeringTransactionId()  { return triggeringTransactionId; }
    public long         getWindowDurationMs()         { return windowDurationMs; }
    public String       getCurrency()                 { return currency; }

    public void setAlertId(String alertId)                         { this.alertId = alertId; }
    public void setPatternType(String patternType)                 { this.patternType = patternType; }
    public void setInvolvedAccounts(List<String> involvedAccounts) { this.involvedAccounts = involvedAccounts; }
    public void setAmounts(List<Double> amounts)                   { this.amounts = amounts; }
    public void setDetectedAtMs(long detectedAtMs)                 { this.detectedAtMs = detectedAtMs; }
    public void setTriggeringTransactionId(String id)              { this.triggeringTransactionId = id; }
    public void setWindowDurationMs(long windowDurationMs)         { this.windowDurationMs = windowDurationMs; }
    public void setCurrency(String currency)                       { this.currency = currency; }

    @Override
    public String toString() {
        return String.format("Alert{type=%s, accounts=%s}", patternType, involvedAccounts);
    }
}
