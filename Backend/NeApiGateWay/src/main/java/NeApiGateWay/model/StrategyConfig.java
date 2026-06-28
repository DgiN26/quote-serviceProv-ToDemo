package NeApiGateWay.model;

import com.fasterxml.jackson.annotation.JsonIgnoreProperties;
import com.fasterxml.jackson.annotation.JsonProperty;

import java.math.BigDecimal;
import java.util.List;
import java.util.Map;

@JsonIgnoreProperties(ignoreUnknown = true)
public class StrategyConfig {

    // ===== ОСНОВНЫЕ ПОЛЯ =====
    private String name;
    private boolean enabled = true;
    private Double allocation;
    private List<String> instruments;

    // ===== СЕКЦИИ СТРАТЕГИИ =====
    @JsonProperty("oscelytor")
    private Map<String, Object> oscelytor;

    @JsonProperty("trend")
    private Map<String, Object> trend;

    @JsonProperty("lc")
    private Map<String, Object> lc;

    @JsonProperty("money_management")  // ← ИЗМЕНЕНО! Теперь читает money_management (с подчёркиванием)
    private Map<String, Object> moneyManagement;

    @JsonProperty("entry")
    private Map<String, Object> entry;

    @JsonProperty("signal_priority")
    private Map<String, Object> signalPriority;

    @JsonProperty("trend_filter")
    private Map<String, Object> trendFilter;

    // ===== СТАРЫЕ ПОЛЯ (для обратной совместимости) =====
    private Map<String, Object> settings;

    // ===================================================================
    // КОНСТРУКТОРЫ
    // ===================================================================

    public StrategyConfig() {}

    // ===================================================================
    // ГЕТТЕРЫ И СЕТТЕРЫ
    // ===================================================================

    public String getName() {
        return name;
    }

    public void setName(String name) {
        this.name = name;
    }

    public boolean isEnabled() {
        return enabled;
    }

    public void setEnabled(boolean enabled) {
        this.enabled = enabled;
    }

    public Double getAllocation() {
        return allocation;
    }

    public void setAllocation(Double allocation) {
        this.allocation = allocation;
    }

    public List<String> getInstruments() {
        return instruments;
    }

    public void setInstruments(List<String> instruments) {
        this.instruments = instruments;
    }

    public Map<String, Object> getOscelytor() {
        return oscelytor;
    }

    public void setOscelytor(Map<String, Object> oscelytor) {
        this.oscelytor = oscelytor;
    }

    public Map<String, Object> getTrend() {
        return trend;
    }

    public void setTrend(Map<String, Object> trend) {
        this.trend = trend;
    }

    public Map<String, Object> getLc() {
        return lc;
    }

    public void setLc(Map<String, Object> lc) {
        this.lc = lc;
    }

    public Map<String, Object> getMoneyManagement() {
        return moneyManagement;
    }

    public void setMoneyManagement(Map<String, Object> moneyManagement) {
        this.moneyManagement = moneyManagement;
    }

    public Map<String, Object> getEntry() {
        return entry;
    }

    public void setEntry(Map<String, Object> entry) {
        this.entry = entry;
    }

    @JsonProperty("signal_priority")
    public Map<String, Object> getSignalPriority() {
        return signalPriority;
    }

    @JsonProperty("signal_priority")
    public void setSignalPriority(Map<String, Object> signalPriority) {
        this.signalPriority = signalPriority;
    }

    @JsonProperty("trend_filter")
    public Map<String, Object> getTrendFilter() {
        return trendFilter;
    }

    @JsonProperty("trend_filter")
    public void setTrendFilter(Map<String, Object> trendFilter) {
        this.trendFilter = trendFilter;
    }

    public Map<String, Object> getSettings() {
        return settings;
    }

    public void setSettings(Map<String, Object> settings) {
        this.settings = settings;
    }

    // ===================================================================
    // ВСПОМОГАТЕЛЬНЫЕ МЕТОДЫ
    // ===================================================================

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

    /**
     * Получить параметры для Oscelytor (приоритет: oscelytor → settings)
     */
    public Map<String, Object> getOscelytorParams() {
        return oscelytor != null ? oscelytor : settings;
    }

    /**
     * Получить параметры для Trend (приоритет: trend → settings)
     */
    public Map<String, Object> getTrendParams() {
        return trend != null ? trend : settings;
    }

    /**
     * Получить параметры для LC (приоритет: lc → settings)
     */
    public Map<String, Object> getLcParams() {
        return lc != null ? lc : settings;
    }

    // ===================================================================
    // TO STRING
    // ===================================================================

    @Override
    public String toString() {
        return "StrategyConfig{" +
                "name='" + name + '\'' +
                ", enabled=" + enabled +
                ", allocation=" + allocation +
                ", instruments=" + instruments +
                '}';
    }
}