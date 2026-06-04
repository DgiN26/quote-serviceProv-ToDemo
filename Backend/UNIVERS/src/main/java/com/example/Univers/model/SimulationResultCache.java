package com.example.Univers.model;

import java.io.Serializable;
import java.math.BigDecimal;
import java.math.RoundingMode;

public class SimulationResultCache implements Serializable {
    private static final long serialVersionUID = 1L;

    private String strategyName;
    private String userId;
    private String initialCapital;  // храним как строку
    private String finalCapital;    // храним как строку
    private int totalTrades;
    private int longTrades;
    private int shortTrades;
    private int stopLossCount;
    private long durationMs;

    public SimulationResultCache() {}

    public SimulationResultCache(SimulationResult result) {
        this.strategyName = result.getStrategyName();
        this.userId = result.getUserId();
        // Округляем до 6 знаков
        this.initialCapital = result.getInitialCapital().setScale(2, RoundingMode.HALF_UP).toString();
        this.finalCapital = result.getFinalCapital().setScale(2, RoundingMode.HALF_UP).toString();
        this.totalTrades = result.getTotalTrades();
        this.longTrades = result.getLongTrades();
        this.shortTrades = result.getShortTrades();
        this.stopLossCount = result.getStopLossCount();
        this.durationMs = result.getDurationMs();
    }

    public SimulationResult toSimulationResult() {
        return new SimulationResult(
                strategyName,
                userId,
                new BigDecimal(initialCapital).setScale(2, RoundingMode.HALF_UP),
                new BigDecimal(finalCapital).setScale(2, RoundingMode.HALF_UP),
                totalTrades,
                longTrades,
                shortTrades,
                stopLossCount,
                durationMs,
                null,
                null
        );
    }

    // Геттеры и сеттеры
    public String getStrategyName() { return strategyName; }
    public void setStrategyName(String strategyName) { this.strategyName = strategyName; }

    public String getUserId() { return userId; }
    public void setUserId(String userId) { this.userId = userId; }

    public String getInitialCapital() { return initialCapital; }
    public void setInitialCapital(String initialCapital) { this.initialCapital = initialCapital; }

    public String getFinalCapital() { return finalCapital; }
    public void setFinalCapital(String finalCapital) { this.finalCapital = finalCapital; }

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
}