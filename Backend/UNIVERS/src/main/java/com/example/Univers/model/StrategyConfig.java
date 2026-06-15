package com.example.Univers.model;

import com.fasterxml.jackson.annotation.JsonProperty;

import java.math.BigDecimal;
import java.util.List;
import java.util.Map;

public class StrategyConfig {
    private String name;
    private boolean enabled = true;
    private Double allocation;
    private List<String> instruments;

    // Основные настройки стратегии
    private Map<String, Object> settings;        // бывший oscelytor
    private Map<String, Object> trend;
    private Map<String, Object> lc;

    // Управление капиталом
    @JsonProperty("money_management")
    private Map<String, Object> moneyManagement;  // ← ЭТО ПОЛЕ ОТСУТСТВОВАЛО!

    // Параметры входа
    private Map<String, Object> entry;

    // Приоритет сигналов и фильтры
    private Map<String, Object> signalPriority;
    private Map<String, Object> trendFilter;

    // Геттеры и сеттеры
    public String getName() { return name; }
    public void setName(String name) { this.name = name; }

    public boolean isEnabled() { return enabled; }
    public void setEnabled(boolean enabled) { this.enabled = enabled; }

    public Double getAllocation() { return allocation; }
    public void setAllocation(Double allocation) { this.allocation = allocation; }

    public List<String> getInstruments() { return instruments; }
    public void setInstruments(List<String> instruments) { this.instruments = instruments; }

    public Map<String, Object> getSettings() { return settings; }
    public void setSettings(Map<String, Object> settings) { this.settings = settings; }

    public Map<String, Object> getTrend() { return trend; }
    public void setTrend(Map<String, Object> trend) { this.trend = trend; }

    public Map<String, Object> getLc() { return lc; }
    public void setLc(Map<String, Object> lc) { this.lc = lc; }

    public Map<String, Object> getMoneyManagement() { return moneyManagement; }
    public void setMoneyManagement(Map<String, Object> moneyManagement) { this.moneyManagement = moneyManagement; }

    public Map<String, Object> getEntry() { return entry; }
    public void setEntry(Map<String, Object> entry) { this.entry = entry; }

    public Map<String, Object> getSignalPriority() { return signalPriority; }
    public void setSignalPriority(Map<String, Object> signalPriority) { this.signalPriority = signalPriority; }

    public Map<String, Object> getTrendFilter() { return trendFilter; }
    public void setTrendFilter(Map<String, Object> trendFilter) { this.trendFilter = trendFilter; }

    /**
     * Получить капитал для этой стратегии (только для режима allocation)
     */
    public BigDecimal getStrategyCapital(BigDecimal totalCapital) {
        if (allocation == null) return totalCapital;
        return totalCapital.multiply(BigDecimal.valueOf(allocation));
    }

    /**
     * Проверяет, должен ли символ быть обработан этой стратегией
     */
    public boolean shouldProcessSymbol(String symbol) {
        if (!enabled) return false;
        if (instruments == null || instruments.isEmpty()) return false;
        if (instruments.contains("ALL")) return true;
        return instruments.contains(symbol);
    }
}