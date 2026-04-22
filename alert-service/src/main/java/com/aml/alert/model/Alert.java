package com.aml.alert.model;

import com.fasterxml.jackson.annotation.JsonIgnoreProperties;

import java.util.List;

/**
 * Deserialised representation of an AML alert consumed from the Kafka
 * {@code aml-alerts} topic.
 *
 * <p>Field names and types must exactly match those produced by the
 * flink-job's {@code Alert} model so Jackson can round-trip the JSON
 * without explicit mapping configuration.
 */
@JsonIgnoreProperties(ignoreUnknown = true)
public class Alert {

    private String       alertId;
    private String       patternType;
    private List<String> involvedAccounts;
    private List<Double> amounts;
    private long         detectedAtMs;
    private String       triggeringTransactionId;
    private long         windowDurationMs;
    private String       currency;
    private String explanation;

    public Alert() {}

    public String       getAlertId()                 { return alertId; }
    public String       getPatternType()             { return patternType; }
    public List<String> getInvolvedAccounts()        { return involvedAccounts; }
    public List<Double> getAmounts()                 { return amounts; }
    public long         getDetectedAtMs()            { return detectedAtMs; }
    public String       getTriggeringTransactionId() { return triggeringTransactionId; }
    public long         getWindowDurationMs()        { return windowDurationMs; }
    public String       getCurrency()                { return currency; }
    public String getExplanation() { return explanation; }

    public void setAlertId(String alertId)                         { this.alertId = alertId; }
    public void setPatternType(String patternType)                 { this.patternType = patternType; }
    public void setInvolvedAccounts(List<String> involvedAccounts) { this.involvedAccounts = involvedAccounts; }
    public void setAmounts(List<Double> amounts)                   { this.amounts = amounts; }
    public void setDetectedAtMs(long detectedAtMs)                 { this.detectedAtMs = detectedAtMs; }
    public void setTriggeringTransactionId(String id)              { this.triggeringTransactionId = id; }
    public void setWindowDurationMs(long windowDurationMs)         { this.windowDurationMs = windowDurationMs; }
    public void setCurrency(String currency)                       { this.currency = currency; }
    public void setExplanation(String v) { this.explanation = v; }

    @Override
    public String toString() {
        return String.format("Alert{id=%s, type=%s, accounts=%s}",
                alertId, patternType, involvedAccounts);
    }
}
