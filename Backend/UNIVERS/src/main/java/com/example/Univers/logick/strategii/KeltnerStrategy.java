/*
package com.example.Univers.logick.strategii;

import java.util.*;

*/
/**
 * KeltnerStrategy — Каналы Кельтнера.
 *
 * ТРИ КОМПОНЕНТА:
 * 1. Oscelytor: Upper, Middle, Lower, ATR (из оригинального LCKetlera.java)
 * 2. Trend: не используется
 * 3. LC: не используется (сигнал = пробой канала, проверяется в MEUniversal)
 *
 * КЛАССИЧЕСКАЯ ФОРМУЛА:
 *   Middle = SMA(close, period)
 *   ATR = ATR(high, low, close, atrPeriod)
 *   Upper = Middle + (Multiplier × ATR)
 *   Lower = Middle - (Multiplier × ATR)
 *
 * КЛЮЧЕВОЕ ОТЛИЧИЕ ОТ БОЛЛИНДЖЕРА:
 *   Ширина канала = Multiplier × ATR (вместо K × StdDev)
 *   ATR учитывает гэпы (true range)
 *//*

public class KeltnerStrategy implements SignalStrategy {

    @Override
    public String getName() { return "keltner"; }

    // ===================================================================
    // OSCELYTOR: точная копия из оригинального LCKetlera.java
    // ===================================================================

    @Override
    public Map<String, Object> calculateOscelytor(List<Double> highs, List<Double> lows, List<Double> closes, Map<String, Object> params) {
        int kcPeriod = getIntParam(params, "kc_period", 20);
        double kcMultiplier = getDoubleParam(params, "kc_multiplier", 1.5);
        int atrPeriod = getIntParam(params, "atr_period", 20);

        int minRequired = Math.max(kcPeriod, atrPeriod);
        if (closes.size() < minRequired) return Collections.emptyMap();

        int lastIdx = closes.size() - 1;

        // Средняя линия
        List<Double> kcPrices = closes.subList(lastIdx - kcPeriod + 1, lastIdx + 1);
        double middle = calculateSMA(kcPrices);

        // ATR (КЛЮЧЕВОЕ ОТЛИЧИЕ: true range учитывает гэпы)
        double atr = calculateATR(highs, lows, closes, atrPeriod, lastIdx);

        // Ширина канала = ATR × множитель (вместо K × StdDev как в Bollinger)
        double channelWidth = atr * kcMultiplier;
        double upper = middle + channelWidth;
        double lower = middle - channelWidth;

        double lastClose = closes.get(lastIdx);

        // Положение цены относительно каналов (сигнал для MEUniversal)
        String position = "INSIDE";
        if (lastClose > upper) position = "ABOVE_UPPER";
        else if (lastClose < lower) position = "BELOW_LOWER";

        Map<String, Object> result = new LinkedHashMap<>();
        result.put("upper_band", upper);
        result.put("middle_band", middle);
        result.put("lower_band", lower);
        result.put("atr", atr);
        result.put("last_close", lastClose);
        result.put("position", position);
        result.put("combined_signal", position.equals("BELOW_LOWER") ? "BUY" :
                position.equals("ABOVE_UPPER") ? "SELL" : "NONE");

        return result;
    }

    private double calculateSMA(List<Double> prices) {
        double sum = 0;
        for (double p : prices) sum += p;
        return sum / prices.size();
    }

    */
/**
     * ATR с True Range (учитывает гэпы).
     * Точная копия из LCKetlera.java.
     *
     * True Range = max(high-low, |high-prevClose|, |low-prevClose|)
     *//*

    private double calculateATR(List<Double> highs, List<Double> lows, List<Double> closes, int period, int index) {
        if (index < period) return 0;

        int startIdx = index - period + 1;

        // Первый TR = high - low
        double sum = highs.get(startIdx) - lows.get(startIdx);

        // Остальные TR с учётом гэпов
        for (int i = startIdx + 1; i <= index; i++) {
            double tr = Math.max(highs.get(i) - lows.get(i),
                    Math.max(Math.abs(highs.get(i) - closes.get(i - 1)),
                            Math.abs(lows.get(i) - closes.get(i - 1))));
            sum += tr;
        }

        return sum / period;
    }

    // ===================================================================
    // TREND: не используется для Keltner
    // ===================================================================

    @Override
    public String calculateTrend(List<Double> closes, Map<String, Object> params) {
        return "NEUTRAL";
    }

    // ===================================================================
    // LC: не используется для Keltner (сигнал = пробой канала)
    // ===================================================================

    @Override
    public Map<String, Object> calculateLC(List<Double> highs, List<Double> lows, List<Double> closes,
                                           Map<String, Object> oscResult, String trend, Map<String, Object> params) {
        String combinedSignal = (String) oscResult.getOrDefault("combined_signal", "NONE");
        return Map.of("combined_signal", combinedSignal);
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

    private double getDoubleParam(Map<String, Object> params, String key, double defaultValue) {
        if (params == null || !params.containsKey(key)) return defaultValue;
        Object value = params.get(key);
        if (value instanceof Number) return ((Number) value).doubleValue();
        try { return Double.parseDouble(value.toString()); } catch (NumberFormatException e) { return defaultValue; }
    }
}*/
