package com.example.Univers.logick.strategii;

import java.util.*;

/**
 * RSIStrategy — ПОЛНЫЙ классический RSI по Уайлдеру.
 *
 * ТРИ КОМПОНЕНТА:
 * 1. Oscelytor: RSI + MA200
 * 2. Trend: close vs MA200
 * 3. LC: ТОЛЬКО дивергенции, БЕЗ комбинирования!
 */
public class RSIStrategy implements Strategy {

    @Override
    public String getName() { return "rsi"; }

    // ===================================================================
    // OSCELYTOR
    // ===================================================================

    @Override
    public Map<String, Object> calculateOscelytor(List<Double> highs, List<Double> lows, List<Double> closes, Map<String, Object> params) {
        int rsiPeriod = getIntParam(params, "rsi_period", 14);
        double oversold = getDoubleParam(params, "oversold", 30.0);
        double overbought = getDoubleParam(params, "overbought", 70.0);
        int maPeriod = getIntParam(params, "ma_period", 200);

        if (closes.size() < rsiPeriod + 1) return Collections.emptyMap();

        List<Double> rsiList = calculateRSI(closes, rsiPeriod);
        List<Double> maList = calculateMA(closes, maPeriod);

        int lastIdx = closes.size() - 1;
        double rsi = rsiList.get(lastIdx);
        double ma = maList.size() > lastIdx ? maList.get(lastIdx) : 0;
        double lastClose = closes.get(lastIdx);

        String zone = "NEUTRAL";
        if (rsi < oversold) zone = "OVERSOLD";
        else if (rsi > overbought) zone = "OVERBOUGHT";

        boolean crossedAboveCenter = false;
        boolean crossedBelowCenter = false;
        if (lastIdx > 0) {
            double prevRsi = rsiList.get(lastIdx - 1);
            crossedAboveCenter = prevRsi <= 50 && rsi > 50;
            crossedBelowCenter = prevRsi >= 50 && rsi < 50;
        }

        String signal = "NONE";
        if ("OVERSOLD".equals(zone)) signal = "BUY";
        else if ("OVERBOUGHT".equals(zone)) signal = "SELL";

        Map<String, Object> result = new LinkedHashMap<>();
        result.put("rsi", rsi);
        result.put("ma", ma);
        result.put("zone", zone);
        result.put("crossed_above_center", crossedAboveCenter);
        result.put("crossed_below_center", crossedBelowCenter);
        result.put("oversold", oversold);
        result.put("overbought", overbought);
        result.put("last_close", lastClose);
        result.put("signal", signal);
        result.put("rsi_list", rsiList);
        result.put("ma_list", maList);

        return result;
    }

    private List<Double> calculateRSI(List<Double> prices, int period) {
        List<Double> rsi = new ArrayList<>();
        if (prices.size() < period + 1) return rsi;
        for (int i = 0; i < period; i++) rsi.add(0.0);

        double avgGain = 0;
        double avgLoss = 0;
        for (int i = 1; i <= period; i++) {
            double change = prices.get(i) - prices.get(i - 1);
            if (change > 0) avgGain += change;
            else avgLoss += Math.abs(change);
        }
        avgGain /= period;
        avgLoss /= period;

        double rs = avgLoss == 0 ? Double.MAX_VALUE : avgGain / avgLoss;
        rsi.add(100.0 - (100.0 / (1.0 + rs)));

        for (int i = period + 1; i < prices.size(); i++) {
            double change = prices.get(i) - prices.get(i - 1);
            if (change > 0) {
                avgGain = (avgGain * (period - 1) + change) / period;
                avgLoss = (avgLoss * (period - 1)) / period;
            } else {
                avgGain = (avgGain * (period - 1)) / period;
                avgLoss = (avgLoss * (period - 1) + Math.abs(change)) / period;
            }
            rsi.add(avgLoss == 0 ? 100.0 : 100.0 - (100.0 / (1.0 + avgGain / avgLoss)));
        }
        return rsi;
    }

    private List<Double> calculateMA(List<Double> prices, int period) {
        List<Double> ma = new ArrayList<>();
        if (prices.size() < period) return ma;
        for (int i = 0; i < period - 1; i++) ma.add(0.0);
        for (int i = period - 1; i < prices.size(); i++) {
            double sum = 0;
            for (int j = i - period + 1; j <= i; j++) sum += prices.get(j);
            ma.add(sum / period);
        }
        return ma;
    }

    // ===================================================================
    // TREND
    // ===================================================================

    @Override
    public String calculateTrend(List<Double> closes, Map<String, Object> params) {
        int maPeriod = getIntParam(params, "trend_ma_period", 200);
        if (closes.size() < maPeriod) return "NEUTRAL";
        double lastClose = closes.get(closes.size() - 1);
        double ma = closes.stream().mapToDouble(d -> d).average().orElse(0);
        if (lastClose > ma) return "BULLISH";
        else if (lastClose < ma) return "BEARISH";
        else return "NEUTRAL";
    }

    // ===================================================================
    // LC — ТОЛЬКО дивергенции, БЕЗ комбинирования!
    // ===================================================================

    @Override
    @SuppressWarnings("unchecked")
    public Map<String, Object> calculateLC(List<Double> highs, List<Double> lows, List<Double> closes,
                                           Map<String, Object> oscResult, String trend, Map<String, Object> params) {
        int rsiPeriod = getIntParam(params, "rsi_period", 14);
        int divergenceLookback = getIntParam(params, "divergence_lookback", 20);

        List<Double> rsiList = (List<Double>) oscResult.get("rsi_list");
        if (rsiList == null || rsiList.size() < rsiPeriod + divergenceLookback) {
            return Map.of("divergence", "NONE");
        }

        int currentIndex = closes.size() - 1;
        String divergence = findDivergence(closes, rsiList, currentIndex, rsiPeriod, divergenceLookback);

        return Map.of("divergence", divergence);
    }

    private String findDivergence(List<Double> prices, List<Double> rsiList, int currentIndex,
                                  int rsiPeriod, int lookback) {
        int lookbackStart = Math.max(rsiPeriod, currentIndex - lookback);

        // Бычья: цена ниже, RSI выше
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
        if (prevLowIdx >= 0 && priceLowIdx >= 0 && priceLowIdx < rsiList.size() && prevLowIdx < rsiList.size()) {
            if (minPrice < prevMin && rsiList.get(priceLowIdx) > rsiList.get(prevLowIdx)) return "BULLISH";
        }

        // Медвежья: цена выше, RSI ниже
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
        if (prevHighIdx >= 0 && priceHighIdx >= 0 && priceHighIdx < rsiList.size() && prevHighIdx < rsiList.size()) {
            if (maxPrice > prevMax && rsiList.get(priceHighIdx) < rsiList.get(prevHighIdx)) return "BEARISH";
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

    private double getDoubleParam(Map<String, Object> params, String key, double defaultValue) {
        if (params == null || !params.containsKey(key)) return defaultValue;
        Object value = params.get(key);
        if (value instanceof Number) return ((Number) value).doubleValue();
        try { return Double.parseDouble(value.toString()); } catch (NumberFormatException e) { return defaultValue; }
    }
}