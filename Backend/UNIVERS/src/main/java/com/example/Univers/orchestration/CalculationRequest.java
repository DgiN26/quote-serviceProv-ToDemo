package com.example.Univers.orchestration;

import com.fasterxml.jackson.annotation.JsonProperty;
import java.util.List;
import java.util.Map;

public class CalculationRequest {

    private String userId;
    private String strategy;
    private List<String> instruments;

    @JsonProperty("from_date")
    private String fromDate;

    @JsonProperty("till_date")
    private String tillDate;

    private Map<String, Object> parameters;

    // Геттеры и сеттеры
    public String getUserId() { return userId; }
    public void setUserId(String userId) { this.userId = userId; }

    public String getStrategy() { return strategy; }
    public void setStrategy(String strategy) { this.strategy = strategy; }

    public List<String> getInstruments() { return instruments; }
    public void setInstruments(List<String> instruments) { this.instruments = instruments; }

    public String getFromDate() { return fromDate; }
    public void setFromDate(String fromDate) { this.fromDate = fromDate; }

    public String getTillDate() { return tillDate; }
    public void setTillDate(String tillDate) { this.tillDate = tillDate; }

    public Map<String, Object> getParameters() { return parameters; }
    public void setParameters(Map<String, Object> parameters) { this.parameters = parameters; }
}