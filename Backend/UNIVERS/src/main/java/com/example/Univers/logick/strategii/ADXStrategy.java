/*
package com.example.Univers.logick.strategii;

import java.util.*;

*/
/**
 * ADXStrategy — Индекс направленного движения (ADX/DMI) по Уайлдеру.
 *
 * ТРИ КОМПОНЕНТА:
 * 1. Oscelytor: +DI, -DI, ADX (из оригинального LCADX.java)
 * 2. Trend: +DI vs -DI при ADX > 25 (из оригинального LCADX.java)
 * 3. LC: не используется (ADX сам является трендовым фильтром)
 *
 * КЛАССИЧЕСКАЯ ФОРМУЛА:
 *   +DM = high - prevHigh (если > 0 и > -DM)
 *   -DM = prevLow - low (если > 0 и > +DM)
 *   TR = max(high-low, |high-prevClose|, |low-prevClose|)
 *   +DI = smoothed(+DM) / smoothed(TR) * 100
 *   -DI = smoothed(-DM) / smoothed(TR) * 100
 *   ADX = EMA от DX (где DX = |+DI - -DI| / (+DI + -DI) * 100)
 *//*

public class ADXStrategy implements SignalStrategy {

    @Override
    public String getName() { return "adx"; }

    // ===================================================================
    // OSCELYTOR
    // ===================================================================

    @Override
    public Map<String, Object> calculateOscelytor(List<Double> highs, List<Double> lows, List<Double> closes, Map<String, Object> params) {
        int adxPeriod = getIntParam(params, "adx_period", 14);
        double trendStrong = getDoubleParam(params, "trend_strong", 25.0);
        double trendWeak = getDoubleParam(params, "trend_weak", 20.0);

        if (highs.size() < adxPeriod + 1) return Collections.emptyMap();

        // +DM, -DM, TR
        List<Double> plusDM = new ArrayList<>();
        List<Double> minusDM = new ArrayList<>();
        List<Double> trList = new ArrayList<>();

        for (int i = 1; i < highs.size(); i++) {
            double high = highs.get(i);
            double low = lows.get(i);
            double prevHigh = highs.get(i - 1);
            double prevLow = lows.get(i - 1);
            double prevClose = closes.get(i - 1);

            double pdm = high - prevHigh;
            double mdm = prevLow - low;

            if (pdm > mdm && pdm > 0) mdm = 0;
            else if (mdm > pdm && mdm > 0) pdm = 0;
            else { pdm = 0; mdm = 0; }

            plusDM.add(pdm);
            minusDM.add(mdm);

            double tr = Math.max(high - low, Math.max(Math.abs(high - prevClose), Math.abs(low - prevClose)));
            trList.add(tr);
        }

        // Сглаживание по Уайлдеру
        List<Double> smoothPlusDM = wilderSmooth(plusDM, adxPeriod);
        List<Double> smoothMinusDM = wilderSmooth(minusDM, adxPeriod);
        List<Double> smoothTR = wilderSmooth(trList, adxPeriod);

        // +DI, -DI, DX, ADX
        List<Double> plusDI = new ArrayList<>();
        List<Double> minusDI = new ArrayList<>();
        List<Double> dxList = new ArrayList<>();

        for (int i = 0; i < smoothPlusDM.size(); i++) {
            double tr = smoothTR.get(i);
            if (tr == 0) continue;
            double pdi = smoothPlusDM.get(i) / tr * 100;
            double mdi = smoothMinusDM.get(i) / tr * 100;
            plusDI.add(pdi);
            minusDI.add(mdi);
            double dx = (pdi + mdi) == 0 ? 0 : Math.abs(pdi - mdi) / (pdi + mdi) * 100;
            dxList.add(dx);
        }

        List<Double> adxList = calculateEMA(dxList, adxPeriod);

        int lastIdx = adxList.size() - 1;
        double lastPlusDI = plusDI.get(lastIdx);
        double lastMinusDI = minusDI.get(lastIdx);
        double lastADX = adxList.get(lastIdx);

        // Направление
        String direction = "NEUTRAL";
        if (lastPlusDI > lastMinusDI && lastADX > trendStrong) direction = "BULLISH";
        else if (lastMinusDI > lastPlusDI && lastADX > trendStrong) direction = "BEARISH";

        // Сигнал для MEUniversal
        String signal = "NONE";
        if (lastPlusDI > lastMinusDI && lastADX > trendStrong) signal = "BUY";
        else if (lastMinusDI > lastPlusDI && lastADX > trendStrong) signal = "SELL";

        Map<String, Object> result = new LinkedHashMap<>();
        result.put("plus_di", lastPlusDI);
        result.put("minus_di", lastMinusDI);
        result.put("adx", lastADX);
        result.put("direction", direction);
        result.put("signal", signal);
        result.put("trend_strong", trendStrong);
        result.put("trend_weak", trendWeak);

        return result;
    }

    private List<Double> wilderSmooth(List<Double> values, int period) {
        List<Double> smoothed = new ArrayList<>();
        if (values.size() < period) return smoothed;
        double sum = 0;
        for (int i = 0; i < period; i++) sum += values.get(i);
        double prev = sum / period;
        smoothed.add(prev);
        for (int i = period; i < values.size(); i++) {
            double current = (prev * (period - 1) + values.get(i)) / period;
            smoothed.add(current);
            prev = current;
        }
        return smoothed;
    }

    private List<Double> calculateEMA(List<Double> values, int period) {
        List<Double> ema = new ArrayList<>();
        if (values.size() < period) return ema;
        double multiplier = 2.0 / (period + 1);
        double sum = 0;
        for (int i = 0; i < period; i++) sum += values.get(i);
        double prev = sum / period;
        for (int i = 0; i < period - 1; i++) ema.add(0.0);
        ema.add(prev);
        for (int i = period; i < values.size(); i++) {
            double current = values.get(i) * multiplier + prev * (1 - multiplier);
            ema.add(current);
            prev = current;
        }
        return ema;
    }

    // ===================================================================
    // TREND — ADX сам является трендовым фильтром
    // ===================================================================

    @Override
    public String calculateTrend(List<Double> closes, Map<String, Object> params) {
        return "NEUTRAL"; // ADX не использует отдельный Trend
    }

    // ===================================================================
    // LC — не используется для ADX
    // ===================================================================

    @Override
    public Map<String, Object> calculateLC(List<Double> highs, List<Double> lows, List<Double> closes,
                                           Map<String, Object> oscResult, String trend, Map<String, Object> params) {
        return Collections.emptyMap(); // ADX самодостаточен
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
