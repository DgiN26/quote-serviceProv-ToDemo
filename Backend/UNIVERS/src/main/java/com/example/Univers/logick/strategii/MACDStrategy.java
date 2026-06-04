/*
package com.example.Univers.logick.strategii;

import java.util.*;

*/
/**
 * MACDStrategy — ПОЛНЫЙ классический MACD по Мерфи.
 *
 * ТРИ КОМПОНЕНТА:
 * 1. Oscelytor: MACD_line, Signal_line, Histogram, пересечения (из оригинального LCMACD.java)
 * 2. Trend: close vs SMA(close, trend_period) (из оригинального LCMACD.java)
 * 3. LC: дивергенции между ценой и MACD (из оригинального LCMACD.java)
 *
 * КЛАССИЧЕСКАЯ ФОРМУЛА:
 *   MACD_line = EMA(12) - EMA(26)
 *   Signal_line = EMA(9) от MACD_line
 *   Histogram = MACD_line - Signal_line
 *//*

public class MACDStrategy implements SignalStrategy {

    @Override
    public String getName() { return "macd"; }

    // ===================================================================
    // OSCELYTOR
    // ===================================================================

    @Override
    public Map<String, Object> calculateOscelytor(List<Double> highs, List<Double> lows, List<Double> closes, Map<String, Object> params) {
        int fastPeriod = getIntParam(params, "fast_period", 12);
        int slowPeriod = getIntParam(params, "slow_period", 26);
        int signalPeriod = getIntParam(params, "signal_period", 9);

        int minRequired = slowPeriod + signalPeriod;
        if (closes.size() < minRequired) return Collections.emptyMap();

        // Рассчитываем EMA
        List<Double> emaFast = calculateEMA(closes, fastPeriod);
        List<Double> emaSlow = calculateEMA(closes, slowPeriod);

        // MACD = EMA_fast - EMA_slow
        List<Double> macdList = new ArrayList<>();
        for (int i = 0; i < closes.size(); i++) {
            if (i < emaFast.size() && i < emaSlow.size()) {
                macdList.add(emaFast.get(i) - emaSlow.get(i));
            } else {
                macdList.add(0.0);
            }
        }

        // Signal = EMA от MACD
        List<Double> signalList = calculateEMA(macdList, signalPeriod);

        int lastIdx = closes.size() - 1;
        double macdLine = macdList.get(lastIdx);
        double signalLine = signalList.get(lastIdx);
        double histogram = macdLine - signalLine;

        // Пересечения
        boolean crossedAbove = false;
        boolean crossedBelow = false;
        if (lastIdx > 0) {
            double prevMacd = macdList.get(lastIdx - 1);
            double prevSignal = signalList.get(lastIdx - 1);
            crossedAbove = prevMacd <= prevSignal && macdLine > signalLine;
            crossedBelow = prevMacd >= prevSignal && macdLine < signalLine;
        }

        // Сигнал для MEUniversal
        String signal = "NONE";
        if (crossedAbove) signal = "BUY";
        else if (crossedBelow) signal = "SELL";

        Map<String, Object> result = new LinkedHashMap<>();
        result.put("macd_line", macdLine);
        result.put("signal_line", signalLine);
        result.put("histogram", histogram);
        result.put("crossed_above", crossedAbove);
        result.put("crossed_below", crossedBelow);
        result.put("signal", signal);
        result.put("macd_list", macdList);
        result.put("signal_list", signalList);

        return result;
    }

    private List<Double> calculateEMA(List<Double> values, int period) {
        List<Double> ema = new ArrayList<>();
        if (values.size() < period) return ema;
        double multiplier = 2.0 / (period + 1);
        double sum = 0;
        for (int i = 0; i < period; i++) sum += values.get(i);
        double previousEMA = sum / period;
        for (int i = 0; i < period - 1; i++) ema.add(0.0);
        ema.add(previousEMA);
        for (int i = period; i < values.size(); i++) {
            double currentEMA = values.get(i) * multiplier + previousEMA * (1 - multiplier);
            ema.add(currentEMA);
            previousEMA = currentEMA;
        }
        return ema;
    }

    // ===================================================================
    // TREND
    // ===================================================================

    @Override
    public String calculateTrend(List<Double> closes, Map<String, Object> params) {
        int trendPeriod = getIntParam(params, "trend_period", 4);
        if (closes.size() < trendPeriod) return "NEUTRAL";
        double sma = closes.stream().mapToDouble(d -> d).average().orElse(0);
        double lastClose = closes.get(closes.size() - 1);
        if (lastClose > sma) return "BULLISH";
        else if (lastClose < sma) return "BEARISH";
        else return "NEUTRAL";
    }

    // ===================================================================
    // LC — ТОЛЬКО дивергенции, БЕЗ комбинирования!
    // ===================================================================

    @Override
    @SuppressWarnings("unchecked")
    public Map<String, Object> calculateLC(List<Double> highs, List<Double> lows, List<Double> closes,
                                           Map<String, Object> oscResult, String trend, Map<String, Object> params) {
        int divergenceLookback = getIntParam(params, "divergence_lookback", 20);

        List<Double> macdList = (List<Double>) oscResult.get("macd_list");
        if (macdList == null || macdList.size() < divergenceLookback) {
            return Map.of("divergence", "NONE");
        }

        int currentIndex = closes.size() - 1;
        String divergence = findDivergence(closes, macdList, currentIndex, divergenceLookback);

        return Map.of("divergence", divergence);
    }

    private String findDivergence(List<Double> prices, List<Double> macdList, int currentIndex, int lookback) {
        int lookbackStart = Math.max(0, currentIndex - lookback);

        // Бычья: цена ниже, MACD выше
        int priceLowIdx = lookbackStart;
        double minPrice = prices.get(lookbackStart);
        for (int i = lookbackStart + 1; i <= currentIndex; i++) {
            if (prices.get(i) < minPrice) { minPrice = prices.get(i); priceLowIdx = i; }
        }
        int prevLowIdx = -1;
        Double prevMin = null;
        for (int i = priceLowIdx - 1; i >= lookbackStart; i--) {
            if (prevMin == null || prices.get(i) < prevMin) { prevMin = prices.get(i); prevLowIdx = i; }
        }
        if (prevLowIdx >= 0 && priceLowIdx >= 0 && priceLowIdx < macdList.size() && prevLowIdx < macdList.size()) {
            if (minPrice < prevMin && macdList.get(priceLowIdx) > macdList.get(prevLowIdx)) return "BULLISH";
        }

        // Медвежья: цена выше, MACD ниже
        int priceHighIdx = lookbackStart;
        double maxPrice = prices.get(lookbackStart);
        for (int i = lookbackStart + 1; i <= currentIndex; i++) {
            if (prices.get(i) > maxPrice) { maxPrice = prices.get(i); priceHighIdx = i; }
        }
        int prevHighIdx = -1;
        Double prevMax = null;
        for (int i = priceHighIdx - 1; i >= lookbackStart; i--) {
            if (prevMax == null || prices.get(i) > prevMax) { prevMax = prices.get(i); prevHighIdx = i; }
        }
        if (prevHighIdx >= 0 && priceHighIdx >= 0 && priceHighIdx < macdList.size() && prevHighIdx < macdList.size()) {
            if (maxPrice > prevMax && macdList.get(priceHighIdx) < macdList.get(prevHighIdx)) return "BEARISH";
        }

        return "NONE";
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
