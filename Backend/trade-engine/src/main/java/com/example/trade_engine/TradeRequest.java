package com.example.trade_engine;

import java.util.List;
import java.util.Map;

/**
 * Заказ от клиента на расчёт стратегии.
 */
public class TradeRequest {

    private String orderId;
    private List<String> symbols;
    private String strategy;          // MACD, RSI, BOLLINGER, ...
    private String startDate;         // 2024-01-01
    private String endDate;           // 2026-04-15
    private double initialCapital;
    private double positionSizePercent;
    private double stopLossPercent;
    private Map<String, Object> params; // дополнительные параметры

    // Геттеры и сеттеры
    public String getOrderId() { return orderId; }
    public void setOrderId(String orderId) { this.orderId = orderId; }

    public List<String> getSymbols() { return symbols; }
    public void setSymbols(List<String> symbols) { this.symbols = symbols; }

    public String getStrategy() { return strategy; }
    public void setStrategy(String strategy) { this.strategy = strategy; }

    public String getStartDate() { return startDate; }
    public void setStartDate(String startDate) { this.startDate = startDate; }

    public String getEndDate() { return endDate; }
    public void setEndDate(String endDate) { this.endDate = endDate; }

    public double getInitialCapital() { return initialCapital; }
    public void setInitialCapital(double initialCapital) { this.initialCapital = initialCapital; }

    public double getPositionSizePercent() { return positionSizePercent; }
    public void setPositionSizePercent(double positionSizePercent) { this.positionSizePercent = positionSizePercent; }

    public double getStopLossPercent() { return stopLossPercent; }
    public void setStopLossPercent(double stopLossPercent) { this.stopLossPercent = stopLossPercent; }

    public Map<String, Object> getParams() { return params; }
    public void setParams(Map<String, Object> params) { this.params = params; }
}