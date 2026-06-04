/*
package com.example.Univers.logick.strategii;

import java.util.*;

*/
/**
 * MACrossStrategy — Стратегия скользящих средних.
 *
 * ТРИ КОМПОНЕНТА:
 * 1. Oscelytor: MA_fast, MA_slow
 * 2. Trend: не используется
 * 3. LC: ТОЛЬКО тип пересечения (Golden/Death Cross), БЕЗ комбинирования!
 *//*

public class MACrossStrategy implements SignalStrategy {

    @Override
    public String getName() { return "ma_cross"; }

    // ===================================================================
    // OSCELYTOR
    // ===================================================================

    @Override
    public Map<String, Object> calculateOscelytor(List<Double> highs, List<Double> lows, List<Double> closes, Map<String, Object> params) {
        int fastPeriod = getIntParam(params, "fast_period", 10);
        int slowPeriod = getIntParam(params, "slow_period", 40);

        int maxPeriod = Math.max(fastPeriod, slowPeriod);
        if (closes.size() < maxPeriod) return Collections.emptyMap();

        int lastIdx = closes.size() - 1;
        double maFast = calculateMA(closes, lastIdx, fastPeriod);
        double maSlow = calculateMA(closes, lastIdx, slowPeriod);
        double prevMaFast = calculateMA(closes, lastIdx - 1, fastPeriod);
        double prevMaSlow = calculateMA(closes, lastIdx - 1, slowPeriod);
        double lastClose = closes.get(lastIdx);

        Map<String, Object> result = new LinkedHashMap<>();
        result.put("ma_fast", maFast);
        result.put("ma_slow", maSlow);
        result.put("prev_ma_fast", prevMaFast);
        result.put("prev_ma_slow", prevMaSlow);
        result.put("last_close", lastClose);
        result.put("signal", "NONE"); // сигнала нет в Oscelytor для MA Cross

        return result;
    }

    private double calculateMA(List<Double> prices, int endIndex, int period) {
        if (endIndex < period - 1) return 0;
        int startIndex = endIndex - period + 1;
        double sum = 0;
        for (int i = startIndex; i <= endIndex; i++) sum += prices.get(i);
        return sum / period;
    }

    // ===================================================================
    // TREND
    // ===================================================================

    @Override
    public String calculateTrend(List<Double> closes, Map<String, Object> params) {
        return "NEUTRAL";
    }

    // ===================================================================
    // LC — ТОЛЬКО тип пересечения, БЕЗ комбинирования!
    // ===================================================================

    @Override
    public Map<String, Object> calculateLC(List<Double> highs, List<Double> lows, List<Double> closes,
                                           Map<String, Object> oscResult, String trend, Map<String, Object> params) {
        double maFast = (double) oscResult.get("ma_fast");
        double maSlow = (double) oscResult.get("ma_slow");
        double prevMaFast = (double) oscResult.get("prev_ma_fast");
        double prevMaSlow = (double) oscResult.get("prev_ma_slow");

        String crossType = "NONE";

        if (prevMaFast <= prevMaSlow && maFast > maSlow) {
            crossType = "GOLDEN_CROSS";
        } else if (prevMaFast >= prevMaSlow && maFast < maSlow) {
            crossType = "DEATH_CROSS";
        }

        return Map.of("cross_type", crossType);
    }

    // ===================================================================
    // ВСПОМОГАТЕЛЬНЫЕ МЕТОДЫ
    // ===================================================================

    private int getIntParam(Map<String, Object> params, String key, int defaultValue) {
        if (params == null || !params.containsKey(key)) return defaultValue;
        Object value = params.get(key);
        if (value instanceof Number) return ((Number) value).intValue();
        try { return Integer.parseInt(value.toString()); } catch (NumberFormatException e) { return defaultValue; }
    }
}*/
