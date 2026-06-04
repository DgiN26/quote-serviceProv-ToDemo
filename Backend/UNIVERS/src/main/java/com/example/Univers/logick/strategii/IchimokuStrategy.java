/*
package com.example.Univers.logick.strategii;

import java.util.*;

*/
/**
 * IchimokuStrategy — Облако Ишимоку (Ichimoku Kinko Hyo).
 *
 * ТРИ КОМПОНЕНТА:
 * 1. Oscelytor: Tenkan, Kijun, Senkou A, Senkou B, Chikou (из оригинального LSIshimoku.java)
 * 2. Trend: не используется (облако само определяет тренд)
 * 3. LC: положение цены относительно облака + комбинированный сигнал (из оригинального LSIshimoku.java)
 *
 * КЛАССИЧЕСКАЯ ФОРМУЛА (Хосода):
 *   Tenkan = (max_high + min_low) / 2 за 9 дней
 *   Kijun = (max_high + min_low) / 2 за 26 дней
 *   Senkou A = (Tenkan + Kijun) / 2 (сдвиг 26)
 *   Senkou B = (max_high + min_low) / 2 за 52 дня (сдвиг 26)
 *   Chikou = close (сдвиг -26)
 *
 * СИГНАЛЫ:
 *   Tenkan > Kijun + цена над облаком → STRONG_BUY
 *   Tenkan < Kijun + цена под облаком → STRONG_SELL
 *//*

public class IchimokuStrategy implements SignalStrategy {

    @Override
    public String getName() { return "ichimoku"; }

    // ===================================================================
    // OSCELYTOR
    // ===================================================================

    @Override
    public Map<String, Object> calculateOscelytor(List<Double> highs, List<Double> lows, List<Double> closes, Map<String, Object> params) {
        int tenkanPeriod = getIntParam(params, "tenkan_period", 9);
        int kijunPeriod = getIntParam(params, "kijun_period", 26);
        int senkouBPeriod = getIntParam(params, "senkou_b_period", 52);
        int shift = getIntParam(params, "shift", 26);

        int maxPeriod = senkouBPeriod + shift;
        if (highs.size() < maxPeriod) return Collections.emptyMap();

        int lastIdx = highs.size() - 1;

        // Tenkan (короткий период)
        double tenkanHigh = maxInRange(highs, lastIdx - tenkanPeriod + 1, lastIdx);
        double tenkanLow = minInRange(lows, lastIdx - tenkanPeriod + 1, lastIdx);
        double tenkan = (tenkanHigh + tenkanLow) / 2.0;

        // Kijun (средний период)
        double kijunHigh = maxInRange(highs, lastIdx - kijunPeriod + 1, lastIdx);
        double kijunLow = minInRange(lows, lastIdx - kijunPeriod + 1, lastIdx);
        double kijun = (kijunHigh + kijunLow) / 2.0;

        // Senkou A (сдвиг 26 вперёд от текущего дня)
        double senkouA = (tenkan + kijun) / 2.0;

        // Senkou B (длинный период, сдвиг 26)
        int senkouIdx = lastIdx - shift;
        double senkouB = 0;
        if (senkouIdx >= senkouBPeriod - 1) {
            double senkouBHigh = maxInRange(highs, senkouIdx - senkouBPeriod + 1, senkouIdx);
            double senkouBLow = minInRange(lows, senkouIdx - senkouBPeriod + 1, senkouIdx);
            senkouB = (senkouBHigh + senkouBLow) / 2.0;
        }

        double lastClose = closes.get(lastIdx);

        // Положение цены относительно облака
        double cloudTop = Math.max(senkouA, senkouB);
        double cloudBottom = Math.min(senkouA, senkouB);

        String cloudPosition = "INSIDE";
        if (lastClose > cloudTop && cloudTop > 0) cloudPosition = "ABOVE";
        else if (lastClose < cloudBottom && cloudBottom > 0) cloudPosition = "BELOW";

        // Tenkan-Kijun Cross
        String tkCross = "NONE";
        if (lastIdx > 0) {
            double prevTenkanHigh = maxInRange(highs, lastIdx - 1 - tenkanPeriod + 1, lastIdx - 1);
            double prevTenkanLow = minInRange(lows, lastIdx - 1 - tenkanPeriod + 1, lastIdx - 1);
            double prevTenkan = (prevTenkanHigh + prevTenkanLow) / 2.0;

            double prevKijunHigh = maxInRange(highs, lastIdx - 1 - kijunPeriod + 1, lastIdx - 1);
            double prevKijunLow = minInRange(lows, lastIdx - 1 - kijunPeriod + 1, lastIdx - 1);
            double prevKijun = (prevKijunHigh + prevKijunLow) / 2.0;

            if (prevTenkan <= prevKijun && tenkan > kijun) tkCross = "GOLDEN_CROSS";
            else if (prevTenkan >= prevKijun && tenkan < kijun) tkCross = "DEATH_CROSS";
        }

        // Сигнал для MEUniversal
        String signal = "NONE";
        if ("GOLDEN_CROSS".equals(tkCross) && "ABOVE".equals(cloudPosition)) signal = "STRONG_BUY";
        else if ("DEATH_CROSS".equals(tkCross) && "BELOW".equals(cloudPosition)) signal = "STRONG_SELL";
        else if ("GOLDEN_CROSS".equals(tkCross)) signal = "BUY";
        else if ("DEATH_CROSS".equals(tkCross)) signal = "SELL";

        Map<String, Object> result = new LinkedHashMap<>();
        result.put("tenkan", tenkan);
        result.put("kijun", kijun);
        result.put("senkou_a", senkouA);
        result.put("senkou_b", senkouB);
        result.put("cloud_top", cloudTop);
        result.put("cloud_bottom", cloudBottom);
        result.put("cloud_position", cloudPosition);
        result.put("tk_cross", tkCross);
        result.put("signal", signal);
        result.put("last_close", lastClose);

        return result;
    }

    private double maxInRange(List<Double> values, int start, int end) {
        double max = values.get(start);
        for (int i = start + 1; i <= end; i++) {
            if (values.get(i) > max) max = values.get(i);
        }
        return max;
    }

    private double minInRange(List<Double> values, int start, int end) {
        double min = values.get(start);
        for (int i = start + 1; i <= end; i++) {
            if (values.get(i) < min) min = values.get(i);
        }
        return min;
    }

    // ===================================================================
    // TREND — облако само определяет тренд
    // ===================================================================

    @Override
    public String calculateTrend(List<Double> closes, Map<String, Object> params) {
        return "NEUTRAL";
    }

    // ===================================================================
    // LC — положение цены относительно облака
    // ===================================================================

    @Override
    public Map<String, Object> calculateLC(List<Double> highs, List<Double> lows, List<Double> closes,
                                           Map<String, Object> oscResult, String trend, Map<String, Object> params) {
        String cloudPosition = (String) oscResult.get("cloud_position");
        String tkCross = (String) oscResult.get("tk_cross");

        // Дополнительная проверка: цена относительно облака
        Map<String, Object> result = new LinkedHashMap<>();
        result.put("cloud_position", cloudPosition);
        result.put("tk_cross", tkCross);

        return result;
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
