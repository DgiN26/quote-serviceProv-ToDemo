/*
package com.example.Univers.logick.strategii;

import java.util.*;

*/
/**
 * BollingerStrategy — Полосы Боллинджера.
 *
 * ТРИ КОМПОНЕНТА:
 * 1. Oscelytor: Upper, Middle, Lower, ATR (из оригинального LCBilindjer.java)
 * 2. Trend: не используется (Bollinger сам показывает перекупленность/перепроданность)
 * 3. LC: не используется (сигнал = пробой полосы, проверяется в MEUniversal)
 *
 * КЛАССИЧЕСКАЯ ФОРМУЛА:
 *   Middle = SMA(close, period)
 *   Upper = Middle + (K × StdDev)
 *   Lower = Middle - (K × StdDev)
 *   ATR = ATR(high, low, close, atrPeriod)
 *//*

public class BollingerStrategy implements SignalStrategy {

    @Override
    public String getName() { return "bollinger"; }

    // ===================================================================
    // OSCELYTOR: точная копия из оригинального LCBilindjer.java
    // ===================================================================

    @Override
    public Map<String, Object> calculateOscelytor(List<Double> highs, List<Double> lows, List<Double> closes, Map<String, Object> params) {
        int bbPeriod = getIntParam(params, "bb_period", 20);
        double bbK = getDoubleParam(params, "bb_k", 2.0);
        int atrPeriod = getIntParam(params, "atr_period", 14);

        int minRequired = Math.max(bbPeriod, atrPeriod);
        if (closes.size() < minRequired) return Collections.emptyMap();

        int lastIdx = closes.size() - 1;

        // Полосы Боллинджера
        List<Double> bbPrices = closes.subList(lastIdx - bbPeriod + 1, lastIdx + 1);
        double middle = calculateSMA(bbPrices);
        double stdDev = calculateStdDev(bbPrices, middle);
        double upper = middle + (bbK * stdDev);
        double lower = middle - (bbK * stdDev);

        // ATR
        double atr = calculateATR(highs, lows, closes, atrPeriod, lastIdx);

        double lastClose = closes.get(lastIdx);

        // Положение цены относительно полос (сигнал для MEUniversal)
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

    */
/**
     * SMA — точная копия из LCBilindjer.java
     *//*

    private double calculateSMA(List<Double> prices) {
        double sum = 0;
        for (double p : prices) sum += p;
        return sum / prices.size();
    }

    */
/**
     * Стандартное отклонение — точная копия из LCBilindjer.java
     *//*

    private double calculateStdDev(List<Double> prices, double mean) {
        if (prices.size() < 2) return 0;
        double sumSq = 0;
        for (double p : prices) {
            double diff = p - mean;
            sumSq += diff * diff;
        }
        return Math.sqrt(sumSq / prices.size());
    }

    */
/**
     * ATR — точная копия из LCBilindjer.java
     *//*

    private double calculateATR(List<Double> highs, List<Double> lows, List<Double> closes, int period, int index) {
        if (index < period) return 0;

        int startIdx = index - period + 1;

        // Первый TR = high - low
        double sum = highs.get(startIdx) - lows.get(startIdx);

        // Остальные TR = max(high-low, |high-prevClose|, |low-prevClose|)
        for (int i = startIdx + 1; i <= index; i++) {
            double tr = Math.max(highs.get(i) - lows.get(i),
                    Math.max(Math.abs(highs.get(i) - closes.get(i - 1)),
                            Math.abs(lows.get(i) - closes.get(i - 1))));
            sum += tr;
        }

        return sum / period;
    }

    // ===================================================================
    // TREND: не используется для Bollinger
    // ===================================================================

    @Override
    public String calculateTrend(List<Double> closes, Map<String, Object> params) {
        return "NEUTRAL";
    }

    // ===================================================================
    // LC: не используется для Bollinger (сигнал = пробой полос)
    // ===================================================================

    @Override
    public Map<String, Object> calculateLC(List<Double> highs, List<Double> lows, List<Double> closes,
                                           Map<String, Object> oscResult, String trend, Map<String, Object> params) {
        // Сигнал уже сформирован в Oscelytor (position = BELOW_LOWER → BUY)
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
