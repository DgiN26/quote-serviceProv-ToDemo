/*
package com.example.Univers.logick.strategii;

import java.util.*;

*/
/**
 * ElliottStrategy — Теория волн Эллиотта.
 *
 * ТРИ КОМПОНЕНТА:
 * 1. Oscelytor: поиск экстремумов, фильтрация, дневные волны A-B-C, Фибоначчи
 * 2. Trend: не используется
 * 3. LC: ТОЛЬКО проверка Фибоначчи, БЕЗ комбинирования!
 *//*

public class ElliottStrategy implements SignalStrategy {

    @Override
    public String getName() { return "elliott"; }

    // ===================================================================
    // OSCELYTOR
    // ===================================================================

    @Override
    public Map<String, Object> calculateOscelytor(List<Double> highs, List<Double> lows, List<Double> closes, Map<String, Object> params) {
        int minWaveLookback = getIntParam(params, "min_wave_lookback", 5);
        double minExtremeDeviation = getDoubleParam(params, "min_extreme_deviation", 0.01);
        double minWaveAmplitude = getDoubleParam(params, "min_wave_amplitude", 0.02);

        if (closes.size() < minWaveLookback * 3) return Collections.emptyMap();

        List<Extremum> extremums = findExtremums(closes, minExtremeDeviation);
        List<Extremum> filtered = filterByAmplitude(extremums, minWaveAmplitude);
        DailyWavePattern dailyWaves = findDailyWaves(filtered);

        double fibRatio = dailyWaves.fibRatio;
        boolean fibOk = isFibOk(fibRatio);

        Map<String, Object> result = new LinkedHashMap<>();
        result.put("extremums_count", extremums.size());
        result.put("filtered_count", filtered.size());
        result.put("daily_wave_type", dailyWaves.type);
        result.put("daily_wave_phase", dailyWaves.phase);
        result.put("fib_ratio", fibRatio);
        result.put("fib_ok", fibOk);
        result.put("wave_a", dailyWaves.waveAPrice);
        result.put("wave_b", dailyWaves.waveBPrice);
        result.put("wave_c", dailyWaves.waveCPrice);
        result.put("signal", "NONE"); // Oscelytor для Elliott не даёт сигнала

        return result;
    }

    private List<Extremum> findExtremums(List<Double> prices, double minDeviation) {
        List<Extremum> extremums = new ArrayList<>();
        for (int i = 1; i < prices.size() - 1; i++) {
            double prev = prices.get(i - 1);
            double curr = prices.get(i);
            double next = prices.get(i + 1);
            if (curr > prev && curr > next) {
                double deviation = Math.abs(curr - prev) / curr;
                if (deviation >= minDeviation) extremums.add(new Extremum(i, true, curr));
            } else if (curr < prev && curr < next) {
                double deviation = Math.abs(curr - prev) / curr;
                if (deviation >= minDeviation) extremums.add(new Extremum(i, false, curr));
            }
        }
        return extremums;
    }

    private List<Extremum> filterByAmplitude(List<Extremum> extremums, double minAmplitude) {
        if (extremums.size() < 3) return extremums;
        List<Extremum> filtered = new ArrayList<>();
        filtered.add(extremums.get(0));
        for (int i = 1; i < extremums.size(); i++) {
            Extremum curr = extremums.get(i);
            Extremum prev = filtered.get(filtered.size() - 1);
            double amplitude = Math.abs(curr.price - prev.price) / prev.price;
            if (amplitude >= minAmplitude || curr.isPeak != prev.isPeak) {
                filtered.add(curr);
            } else {
                if ((prev.isPeak && curr.price > prev.price) || (!prev.isPeak && curr.price < prev.price)) {
                    filtered.set(filtered.size() - 1, curr);
                }
            }
        }
        return filtered;
    }

    private DailyWavePattern findDailyWaves(List<Extremum> extremums) {
        DailyWavePattern result = new DailyWavePattern();
        if (extremums.size() < 3) return result;
        for (int i = extremums.size() - 3; i >= 0; i--) {
            Extremum e1 = extremums.get(i);
            Extremum e2 = extremums.get(i + 1);
            Extremum e3 = extremums.get(i + 2);
            if (e1.isPeak && !e2.isPeak && e3.isPeak) {
                double waveA = Math.abs(e1.price - e2.price);
                double waveC = Math.abs(e3.price - e2.price);
                result.fibRatio = waveA != 0 ? waveC / waveA : 0;
                result.type = "CORRECTIVE_ABC_BEARISH";
                result.phase = "WAVE_C_COMPLETED";
                result.waveAPrice = e1.price;
                result.waveBPrice = e2.price;
                result.waveCPrice = e3.price;
                break;
            } else if (!e1.isPeak && e2.isPeak && !e3.isPeak) {
                double waveA = Math.abs(e2.price - e1.price);
                double waveC = Math.abs(e2.price - e3.price);
                result.fibRatio = waveA != 0 ? waveC / waveA : 0;
                result.type = "CORRECTIVE_ABC_BULLISH";
                result.phase = "WAVE_C_COMPLETED";
                result.waveAPrice = e1.price;
                result.waveBPrice = e2.price;
                result.waveCPrice = e3.price;
                break;
            }
        }
        return result;
    }

    private boolean isFibOk(double fibRatio) {
        if (fibRatio == 0) return false;
        double[] fibLevels = {0.382, 0.500, 0.618, 0.786, 1.000, 1.272, 1.618};
        double tolerance = 0.15;
        for (double level : fibLevels) {
            if (Math.abs(fibRatio - level) < tolerance) return true;
        }
        return false;
    }

    // ===================================================================
    // TREND
    // ===================================================================

    @Override
    public String calculateTrend(List<Double> closes, Map<String, Object> params) {
        return "NEUTRAL";
    }

    // ===================================================================
    // LC — ТОЛЬКО проверка Фибоначчи, БЕЗ комбинирования!
    // ===================================================================

    @Override
    public Map<String, Object> calculateLC(List<Double> highs, List<Double> lows, List<Double> closes,
                                           Map<String, Object> oscResult, String trend, Map<String, Object> params) {
        boolean fibOk = (boolean) oscResult.getOrDefault("fib_ok", false);
        double fibRatio = (double) oscResult.getOrDefault("fib_ratio", 0.0);
        String waveType = (String) oscResult.getOrDefault("daily_wave_type", "UNKNOWN");
        String wavePhase = (String) oscResult.getOrDefault("daily_wave_phase", "UNKNOWN");

        Map<String, Object> result = new LinkedHashMap<>();
        result.put("fib_ok", fibOk);
        result.put("fib_ratio", fibRatio);
        result.put("wave_type", waveType);
        result.put("wave_phase", wavePhase);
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

    private double getDoubleParam(Map<String, Object> params, String key, double defaultValue) {
        if (params == null || !params.containsKey(key)) return defaultValue;
        Object value = params.get(key);
        if (value instanceof Number) return ((Number) value).doubleValue();
        try { return Double.parseDouble(value.toString()); } catch (NumberFormatException e) { return defaultValue; }
    }

    // ===================================================================
    // ВНУТРЕННИЕ КЛАССЫ
    // ===================================================================

    private static class Extremum {
        int index;
        boolean isPeak;
        double price;
        Extremum(int index, boolean isPeak, double price) {
            this.index = index; this.isPeak = isPeak; this.price = price;
        }
    }

    private static class DailyWavePattern {
        String type = "UNKNOWN";
        String phase = "UNKNOWN";
        double waveAPrice;
        double waveBPrice;
        double waveCPrice;
        double fibRatio;
    }
}*/
