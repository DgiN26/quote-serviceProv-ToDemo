package com.example.Univers.model;

import com.fasterxml.jackson.annotation.JsonIgnoreProperties;
import com.fasterxml.jackson.databind.annotation.JsonDeserialize;
import com.fasterxml.jackson.databind.annotation.JsonSerialize;
import com.fasterxml.jackson.databind.deser.std.NumberDeserializers;
import com.fasterxml.jackson.databind.deser.std.StringDeserializer;
import com.fasterxml.jackson.databind.ser.std.ToStringSerializer;

import java.io.Serializable;
import java.math.BigDecimal;

@JsonIgnoreProperties(ignoreUnknown = true)
public class SimulationResult implements Serializable {

    private static final long serialVersionUID = 1L;

    private String strategyName;
    private String userId;

    @JsonSerialize(using = ToStringSerializer.class)
    @JsonDeserialize(using = StringDeserializer.class)
    private BigDecimal initialCapital;

    @JsonSerialize(using = ToStringSerializer.class)
    @JsonDeserialize(using = StringDeserializer.class)
    private BigDecimal finalCapital;
    private int totalTrades;
    private int longTrades;
    private int shortTrades;
    private int stopLossCount;
    private long durationMs;
    private String tradeLogPath;
    private String otchetLogPath;

    public SimulationResult() {}

    public SimulationResult(String strategyName, String userId, BigDecimal initialCapital,
                            BigDecimal finalCapital, int totalTrades, int longTrades,
                            int shortTrades, int stopLossCount, long durationMs,
                            String tradeLogPath, String otchetLogPath) {
        this.strategyName = strategyName;
        this.userId = userId;
        this.initialCapital = initialCapital;
        this.finalCapital = finalCapital;
        this.totalTrades = totalTrades;
        this.longTrades = longTrades;
        this.shortTrades = shortTrades;
        this.stopLossCount = stopLossCount;
        this.durationMs = durationMs;
        this.tradeLogPath = tradeLogPath;
        this.otchetLogPath = otchetLogPath;
    }

    // Геттеры и сеттеры
    public String getStrategyName() { return strategyName; }
    public void setStrategyName(String strategyName) { this.strategyName = strategyName; }

    public String getUserId() { return userId; }
    public void setUserId(String userId) { this.userId = userId; }

    public BigDecimal getInitialCapital() { return initialCapital; }
    public void setInitialCapital(BigDecimal initialCapital) { this.initialCapital = initialCapital; }

    public BigDecimal getFinalCapital() { return finalCapital; }
    public void setFinalCapital(BigDecimal finalCapital) { this.finalCapital = finalCapital; }

    public int getTotalTrades() { return totalTrades; }
    public void setTotalTrades(int totalTrades) { this.totalTrades = totalTrades; }

    public int getLongTrades() { return longTrades; }
    public void setLongTrades(int longTrades) { this.longTrades = longTrades; }

    public int getShortTrades() { return shortTrades; }
    public void setShortTrades(int shortTrades) { this.shortTrades = shortTrades; }

    public int getStopLossCount() { return stopLossCount; }
    public void setStopLossCount(int stopLossCount) { this.stopLossCount = stopLossCount; }

    public long getDurationMs() { return durationMs; }
    public void setDurationMs(long durationMs) { this.durationMs = durationMs; }

    public String getTradeLogPath() { return tradeLogPath; }
    public void setTradeLogPath(String tradeLogPath) { this.tradeLogPath = tradeLogPath; }

    public String getOtchetLogPath() { return otchetLogPath; }
    public void setOtchetLogPath(String otchetLogPath) { this.otchetLogPath = otchetLogPath; }

    public BigDecimal getProfit() {
        return finalCapital.subtract(initialCapital);
    }

    public BigDecimal getProfitPercent() {
        return getProfit().divide(initialCapital, 6, java.math.RoundingMode.HALF_UP)
                .multiply(new BigDecimal("100"));
    }
}