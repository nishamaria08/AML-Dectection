package com.aml.dashboard.model;

import com.fasterxml.jackson.annotation.JsonIgnoreProperties;
import java.util.List;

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
    private String       explanation;

    public Alert() {}

    public String       getAlertId()                 { return alertId; }
    public String       getPatternType()             { return patternType; }
    public List<String> getInvolvedAccounts()        { return involvedAccounts; }
    public List<Double> getAmounts()                 { return amounts; }
    public long         getDetectedAtMs()            { return detectedAtMs; }
    public String       getTriggeringTransactionId() { return triggeringTransactionId; }
    public long         getWindowDurationMs()        { return windowDurationMs; }
    public String       getCurrency()                { return currency; }
    public String       getExplanation()             { return explanation; }

    public void setAlertId(String v)                { this.alertId = v; }
    public void setPatternType(String v)            { this.patternType = v; }
    public void setInvolvedAccounts(List<String> v) { this.involvedAccounts = v; }
    public void setAmounts(List<Double> v)          { this.amounts = v; }
    public void setDetectedAtMs(long v)             { this.detectedAtMs = v; }
    public void setTriggeringTransactionId(String v){ this.triggeringTransactionId = v; }
    public void setWindowDurationMs(long v)         { this.windowDurationMs = v; }
    public void setCurrency(String v)               { this.currency = v; }
    public void setExplanation(String v)            { this.explanation = v; }
}