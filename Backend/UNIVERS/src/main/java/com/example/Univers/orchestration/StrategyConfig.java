package com.example.Univers.orchestration;

import java.util.Map;

/**
 * Конфигурация одной стратегии
 */
public class StrategyConfig {

    private boolean enabled;
    private Map<String, Object> oscelytor;
    private Map<String, Object> trend;
    private Map<String, Object> lc;
    private Map<String, Object> me;
    private Map<String, Object> moneyManagement;
    private Map<String, Object> entry;
    private Map<String, Object> signalPriority;
    private Map<String, Object> trendFilter;

    // Геттеры и сеттеры
    public boolean isEnabled() { return enabled; }
    public void setEnabled(boolean enabled) { this.enabled = enabled; }

    public Map<String, Object> getOscelytor() { return oscelytor; }
    public void setOscelytor(Map<String, Object> oscelytor) { this.oscelytor = oscelytor; }

    public Map<String, Object> getTrend() { return trend; }
    public void setTrend(Map<String, Object> trend) { this.trend = trend; }

    public Map<String, Object> getLc() { return lc; }
    public void setLc(Map<String, Object> lc) { this.lc = lc; }

    public Map<String, Object> getMe() { return me; }
    public void setMe(Map<String, Object> me) { this.me = me; }

    public Map<String, Object> getMoneyManagement() { return moneyManagement; }
    public void setMoneyManagement(Map<String, Object> moneyManagement) { this.moneyManagement = moneyManagement; }

    public Map<String, Object> getEntry() { return entry; }
    public void setEntry(Map<String, Object> entry) { this.entry = entry; }

    public Map<String, Object> getSignalPriority() { return signalPriority; }
    public void setSignalPriority(Map<String, Object> signalPriority) { this.signalPriority = signalPriority; }

    public Map<String, Object> getTrendFilter() { return trendFilter; }
    public void setTrendFilter(Map<String, Object> trendFilter) { this.trendFilter = trendFilter; }

    public Map<String, Object> getFullConfig() {
        Map<String, Object> full = new java.util.LinkedHashMap<>();
        if (moneyManagement != null) full.put("money_management", moneyManagement);
        if (entry != null) full.put("entry", entry);
        if (signalPriority != null) full.put("signal_priority", signalPriority);
        if (trendFilter != null) full.put("trend_filter", trendFilter);
        if (oscelytor != null) full.put("oscelytor", oscelytor);
        if (trend != null) full.put("trend", trend);
        if (lc != null) full.put("lc", lc);
        if (me != null) full.put("me", me);
        return full;
    }
}