/*
package com.example.Univers.logick.strategii;

import java.util.*;

*/
/**
 * TurtleStrategy — Стратегия Черепах (Turtle Trading System).
 * Основана на LevelsCalculator.java и MinuteExecutor.java.
 *
 * ТРИ КОМПОНЕНТА:
 * 1. Oscelytor: High20, Low20, High55, Low55 (уровни пробоя)
 * 2. Trend: не используется (пробой сам определяет направление)
 * 3. LC: не используется (сигнал = пробой уровня)
 *
 * КЛАССИЧЕСКАЯ ЛОГИКА (Ричард Деннис):
 *   System 1: entry=20 дней, exit=10 дней
 *   System 2: entry=55 дней, exit=20 дней
 *   LONG: цена > High20 (или High55)
 *   SHORT: цена < Low20 (или Low55)
 *   EXIT LONG: цена < Low10Exit (или Low20Exit)
 *   EXIT SHORT: цена > High10Exit (или High20Exit)
 *//*

public class TurtleStrategy implements SignalStrategy {

    @Override
    public String getName() { return "turtle"; }

    // ===================================================================
    // OSCELYTOR
    // ===================================================================

    @Override
    public Map<String, Object> calculateOscelytor(List<Double> highs, List<Double> lows, List<Double> closes, Map<String, Object> params) {
        int system1Entry = getIntParam(params, "system1_entry", 20);
        int system1Exit = getIntParam(params, "system1_exit", 10);
        int system2Entry = getIntParam(params, "system2_entry", 55);
        int system2Exit = getIntParam(params, "system2_exit", 20);
        boolean useSystem1 = getBooleanParam(params, "use_system1", true);
        boolean useSystem2 = getBooleanParam(params, "use_system2", true);

        int maxPeriod = Math.max(Math.max(system1Entry, system1Exit), Math.max(system2Entry, system2Exit));
        if (highs.size() < maxPeriod) return Collections.emptyMap();

        int lastIdx = highs.size() - 1;
        double lastClose = closes.get(lastIdx);

        // System 1 (20 дней)
        double high20 = 0, low20 = 0, high20Exit = 0, low20Exit = 0;
        if (useSystem1) {
            high20 = maxInRange(highs, lastIdx - system1Entry, lastIdx - 1); // не включая сегодня
            low20 = minInRange(lows, lastIdx - system1Entry, lastIdx - 1);
            high20Exit = maxInRange(highs, lastIdx - system1Exit, lastIdx - 1);
            low20Exit = minInRange(lows, lastIdx - system1Exit, lastIdx - 1);
        }

        // System 2 (55 дней)
        double high55 = 0, low55 = 0, high55Exit = 0, low55Exit = 0;
        if (useSystem2) {
            high55 = maxInRange(highs, lastIdx - system2Entry, lastIdx - 1);
            low55 = minInRange(lows, lastIdx - system2Entry, lastIdx - 1);
            high55Exit = maxInRange(highs, lastIdx - system2Exit, lastIdx - 1);
            low55Exit = minInRange(lows, lastIdx - system2Exit, lastIdx - 1);
        }

        // Сигнал для MEUniversal
        String signal = "NONE";
        if (useSystem1 && lastClose >= high20) signal = "BUY";
        else if (useSystem1 && lastClose <= low20) signal = "SELL";
        else if (useSystem2 && lastClose >= high55) signal = "BUY";
        else if (useSystem2 && lastClose <= low55) signal = "SELL";

        Map<String, Object> result = new LinkedHashMap<>();
        result.put("high20", high20);
        result.put("low20", low20);
        result.put("high20_exit", high20Exit);
        result.put("low20_exit", low20Exit);
        result.put("high55", high55);
        result.put("low55", low55);
        result.put("high55_exit", high55Exit);
        result.put("low55_exit", low55Exit);
        result.put("last_close", lastClose);
        result.put("signal", signal);

        return result;
    }

    private double maxInRange(List<Double> values, int start, int end) {
        if (start < 0) start = 0;
        if (end >= values.size()) end = values.size() - 1;
        if (start > end) return 0;
        double max = values.get(start);
        for (int i = start + 1; i <= end; i++) {
            if (values.get(i) > max) max = values.get(i);
        }
        return max;
    }

    private double minInRange(List<Double> values, int start, int end) {
        if (start < 0) start = 0;
        if (end >= values.size()) end = values.size() - 1;
        if (start > end) return 0;
        double min = values.get(start);
        for (int i = start + 1; i <= end; i++) {
            if (values.get(i) < min) min = values.get(i);
        }
        return min;
    }

    // ===================================================================
    // TREND — не используется
    // ===================================================================

    @Override
    public String calculateTrend(List<Double> closes, Map<String, Object> params) {
        return "NEUTRAL";
    }

    // ===================================================================
    // LC — не используется
    // ===================================================================

    @Override
    public Map<String, Object> calculateLC(List<Double> highs, List<Double> lows, List<Double> closes,
                                           Map<String, Object> oscResult, String trend, Map<String, Object> params) {
        return Collections.emptyMap();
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

    private boolean getBooleanParam(Map<String, Object> params, String key, boolean defaultValue) {
        if (params == null || !params.containsKey(key)) return defaultValue;
        Object value = params.get(key);
        if (value instanceof Boolean) return (Boolean) value;
        return Boolean.parseBoolean(value.toString());
    }
}*/
