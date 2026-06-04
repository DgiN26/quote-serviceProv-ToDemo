/*
package com.example.Univers.logick.strategii;

import java.util.*;

*/
/**
 * StochasticStrategy — ПОЛНЫЙ классический Стохастик по Мерфи.
 *
 * ТРИ КОМПОНЕНТА:
 * 1. Oscelytor: %K, %D, Slow %K, зоны, пересечения (из оригинального Oscelytor.java)
 * 2. Trend: close vs SMA(close, trend_period) (из оригинального Trend.java)
 * 3. LC: дивергенции между ценой и %D (из оригинального LCStochasticStock.java)
 *
 * ВАЖНО: LC НЕ комбинирует сигналы. Только возвращает divergence.
 * Комбинацию делает MEUniversal.
 *//*

public class StochasticStrategy implements SignalStrategy {

    @Override
    public String getName() { return "stochastic"; }

    // ===================================================================
    // OSCELYTOR
    // ===================================================================

    @Override
    public Map<String, Object> calculateOscelytor(List<Double> highs, List<Double> lows, List<Double> closes, Map<String, Object> params) {
        int kPeriod = getIntParam(params, "k_period", 14);
        int dPeriod = getIntParam(params, "d_period", 3);
        int slowPercent = getIntParam(params, "slow_percent", 3);
        double oversold = getDoubleParam(params, "oversold", 20.0);
        double overbought = getDoubleParam(params, "overbought", 80.0);
        String smoothingType = getStringParam(params, "smoothing_type", "SMA");

        int minRequired = kPeriod + dPeriod + slowPercent;
        if (closes.size() < minRequired) return Collections.emptyMap();

        List<Double> kList = calculateFastK(highs, lows, closes, kPeriod);
        List<Double> dList = calculateSmoothed(kList, dPeriod, smoothingType);
        List<Double> slowKList = calculateSmoothed(kList, slowPercent, smoothingType);

        int lastIdx = closes.size() - 1;
        double fastK = kList.get(lastIdx);
        double slowK = slowKList.get(lastIdx);
        double slowD = dList.get(lastIdx);

        String zone = "NEUTRAL";
        if (slowK < oversold) zone = "OVERSOLD";
        else if (slowK > overbought) zone = "OVERBOUGHT";

        boolean crossedAbove = false;
        boolean crossedBelow = false;
        if (lastIdx > 0) {
            double prevSlowK = slowKList.get(lastIdx - 1);
            double prevSlowD = dList.get(lastIdx - 1);
            crossedAbove = prevSlowK <= prevSlowD && slowK > slowD;
            crossedBelow = prevSlowK >= prevSlowD && slowK < slowD;
        }

        // Сигнал на основе пересечений (для MEUniversal)
        String signal = "NONE";
        if (crossedAbove && "OVERSOLD".equals(zone)) signal = "BUY";
        else if (crossedBelow && "OVERBOUGHT".equals(zone)) signal = "SELL";

        Map<String, Object> result = new LinkedHashMap<>();
        result.put("fast_k", fastK);
        result.put("slow_k", slowK);
        result.put("slow_d", slowD);
        result.put("zone", zone);
        result.put("crossed_above", crossedAbove);
        result.put("crossed_below", crossedBelow);
        result.put("oversold", oversold);
        result.put("overbought", overbought);
        result.put("signal", signal);
        result.put("k_list", kList);
        result.put("d_list", dList);
        result.put("slow_k_list", slowKList);

        return result;
    }

    private List<Double> calculateFastK(List<Double> highs, List<Double> lows, List<Double> closes, int kPeriod) {
        List<Double> kList = new ArrayList<>();
        for (int i = 0; i < closes.size(); i++) {
            if (i < kPeriod - 1) { kList.add(0.0); continue; }
            int startIdx = i - kPeriod + 1;
            double minLow = lows.get(startIdx);
            double maxHigh = highs.get(startIdx);
            for (int j = startIdx + 1; j <= i; j++) {
                if (lows.get(j) < minLow) minLow = lows.get(j);
                if (highs.get(j) > maxHigh) maxHigh = highs.get(j);
            }
            double close = closes.get(i);
            double range = maxHigh - minLow;
            kList.add(range == 0 ? 50.0 : (close - minLow) / range * 100);
        }
        return kList;
    }

    private List<Double> calculateSmoothed(List<Double> values, int period, String smoothingType) {
        return "EMA".equalsIgnoreCase(smoothingType) ? calculateEMA(values, period) : calculateSMA(values, period);
    }

    private List<Double> calculateSMA(List<Double> values, int period) {
        List<Double> sma = new ArrayList<>();
        for (int i = 0; i < period - 1; i++) sma.add(0.0);
        for (int i = period - 1; i < values.size(); i++) {
            double sum = 0;
            for (int j = i - period + 1; j <= i; j++) sum += values.get(j);
            sma.add(sum / period);
        }
        return sma;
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
        String smoothingType = getStringParam(params, "trend_smoothing", "SMA");
        if (closes.size() < trendPeriod) return "NEUTRAL";
        double average = "EMA".equalsIgnoreCase(smoothingType) ? calculateEMAValue(closes) : calculateSMAValue(closes);
        double lastClose = closes.get(closes.size() - 1);
        if (lastClose > average) return "BULLISH";
        else if (lastClose < average) return "BEARISH";
        else return "NEUTRAL";
    }

    private double calculateSMAValue(List<Double> values) {
        double sum = 0;
        for (double v : values) sum += v;
        return sum / values.size();
    }

    private double calculateEMAValue(List<Double> values) {
        double multiplier = 2.0 / (values.size() + 1);
        double ema = values.get(0);
        for (int i = 1; i < values.size(); i++) ema = values.get(i) * multiplier + ema * (1 - multiplier);
        return ema;
    }

    // ===================================================================
    // LC — ТОЛЬКО дивергенции, БЕЗ комбинирования!
    // ===================================================================

    @Override
    @SuppressWarnings("unchecked")
    public Map<String, Object> calculateLC(List<Double> highs, List<Double> lows, List<Double> closes,
                                           Map<String, Object> oscResult, String trend, Map<String, Object> params) {
        int kPeriod = getIntParam(params, "k_period", 14);
        int divergenceLookback = getIntParam(params, "divergence_lookback", 20);
        boolean hiddenDivergence = getBooleanParam(params, "hidden_divergence", false);

        List<Double> dList = (List<Double>) oscResult.get("d_list");
        if (dList == null || dList.size() < kPeriod + divergenceLookback) {
            return Map.of("divergence", "NONE");
        }

        int currentIndex = closes.size() - 1;
        String divergence = findDivergence(closes, dList, currentIndex, kPeriod, divergenceLookback, hiddenDivergence);

        return Map.of("divergence", divergence);
    }

    private String findDivergence(List<Double> prices, List<Double> dList, int currentIndex,
                                  int kPeriod, int lookback, boolean hiddenDivergence) {
        int lookbackStart = Math.max(kPeriod, currentIndex - lookback);

        // Бычья дивергенция
        int priceLowIndex = lookbackStart;
        double minPrice = prices.get(lookbackStart);
        for (int i = lookbackStart + 1; i <= currentIndex; i++) {
            if (prices.get(i) < minPrice) { minPrice = prices.get(i); priceLowIndex = i; }
        }
        int prevPriceLowIndex = -1;
        Double prevMinPrice = null;
        for (int i = priceLowIndex - 1; i >= lookbackStart; i--) {
            if (prevMinPrice == null || prices.get(i) < prevMinPrice) { prevMinPrice = prices.get(i); prevPriceLowIndex = i; }
        }
        if (prevPriceLowIndex >= 0 && priceLowIndex >= 0
                && priceLowIndex < dList.size() && prevPriceLowIndex < dList.size()) {
            if (!hiddenDivergence) {
                if (minPrice < prevMinPrice && dList.get(priceLowIndex) > dList.get(prevPriceLowIndex)) return "BULLISH";
            } else {
                if (minPrice > prevMinPrice && dList.get(priceLowIndex) < dList.get(prevPriceLowIndex)) return "BULLISH";
            }
        }

        // Медвежья дивергенция
        int priceHighIndex = lookbackStart;
        double maxPrice = prices.get(lookbackStart);
        for (int i = lookbackStart + 1; i <= currentIndex; i++) {
            if (prices.get(i) > maxPrice) { maxPrice = prices.get(i); priceHighIndex = i; }
        }
        int prevPriceHighIndex = -1;
        Double prevMaxPrice = null;
        for (int i = priceHighIndex - 1; i >= lookbackStart; i--) {
            if (prevMaxPrice == null || prices.get(i) > prevMaxPrice) { prevMaxPrice = prices.get(i); prevPriceHighIndex = i; }
        }
        if (prevPriceHighIndex >= 0 && priceHighIndex >= 0
                && priceHighIndex < dList.size() && prevPriceHighIndex < dList.size()) {
            if (!hiddenDivergence) {
                if (maxPrice > prevMaxPrice && dList.get(priceHighIndex) < dList.get(prevPriceHighIndex)) return "BEARISH";
            } else {
                if (maxPrice < prevMaxPrice && dList.get(priceHighIndex) > dList.get(prevPriceHighIndex)) return "BEARISH";
            }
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

    private boolean getBooleanParam(Map<String, Object> params, String key, boolean defaultValue) {
        if (params == null || !params.containsKey(key)) return defaultValue;
        Object value = params.get(key);
        if (value instanceof Boolean) return (Boolean) value;
        return Boolean.parseBoolean(value.toString());
    }

    private String getStringParam(Map<String, Object> params, String key, String defaultValue) {
        if (params == null || !params.containsKey(key)) return defaultValue;
        return params.get(key).toString();
    }
}*/
