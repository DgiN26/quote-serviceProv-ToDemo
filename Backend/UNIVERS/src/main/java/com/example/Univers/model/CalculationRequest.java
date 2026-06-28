package com.example.Univers.model;

import com.fasterxml.jackson.annotation.JsonIgnoreProperties;
import com.fasterxml.jackson.annotation.JsonProperty;

import java.math.BigDecimal;
import java.util.List;

@JsonIgnoreProperties(ignoreUnknown = true)
public class CalculationRequest {
    private String userId;

    @JsonProperty("total_capital")
    private BigDecimal totalCapital;

    @JsonProperty("capital_mode")
    private String capitalMode = "shared";  // "allocation" или "shared"

    @JsonProperty("from_date")
    private String fromDate;

    @JsonProperty("till_date")
    private String tillDate;

    private List<String> instruments;
    private List<StrategyConfig> strategies;

    // геттеры и сеттеры
    public String getUserId() { return userId; }
    public void setUserId(String userId) { this.userId = userId; }

    public BigDecimal getTotalCapital() { return totalCapital; }
    public void setTotalCapital(BigDecimal totalCapital) { this.totalCapital = totalCapital; }

    public String getCapitalMode() { return capitalMode; }
    public void setCapitalMode(String capitalMode) { this.capitalMode = capitalMode; }

    public String getFromDate() { return fromDate; }
    public void setFromDate(String fromDate) { this.fromDate = fromDate; }

    public String getTillDate() { return tillDate; }
    public void setTillDate(String tillDate) { this.tillDate = tillDate; }

    public List<String> getInstruments() { return instruments; }
    public void setInstruments(List<String> instruments) { this.instruments = instruments; }

    public List<StrategyConfig> getStrategies() { return strategies; }
    public void setStrategies(List<StrategyConfig> strategies) { this.strategies = strategies; }

    public boolean isAllocationMode() {
        return "allocation".equalsIgnoreCase(capitalMode);
    }

    public boolean isSharedMode() {
        return "shared".equalsIgnoreCase(capitalMode);
    }
}