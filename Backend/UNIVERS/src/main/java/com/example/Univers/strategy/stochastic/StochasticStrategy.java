package com.example.Univers.strategy.stochastic;

import com.example.Univers.service.DataLoadService;
import com.example.Univers.strategy.Strategy;
import org.springframework.stereotype.Component;

import java.util.*;

@Component
public class StochasticStrategy implements Strategy {

    @Override
    public String getName() {
        return "stochastic";
    }

    // ===================================================================
    // OSCELYTOR — Java (SMA)
    // ===================================================================

    @Override
    public boolean isOscelytorRequired() {
        return true;
    }

    @Override
    public Map<String, Map<String, Map<String, Object>>> calculateOscelytorJava(
            Map<String, DataLoadService.DailyHistory> allData,
            Map<String, Object> params) {

        final int kPeriod = getIntParam(params, "k_period", 14);
        final int dPeriod = getIntParam(params, "d_period", 3);
        final int slowPercent = getIntParam(params, "slow_percent", 3);
        final double oversold = getDoubleParam(params, "oversold", 20.0);
        final double overbought = getDoubleParam(params, "overbought", 80.0);

        Map<String, Map<String, Map<String, Object>>> result = new LinkedHashMap<>();

        for (Map.Entry<String, DataLoadService.DailyHistory> entry : allData.entrySet()) {
            String symbol = entry.getKey();
            DataLoadService.DailyHistory data = entry.getValue();

            if (data.size() < kPeriod + dPeriod + slowPercent) continue;

            Map<String, Map<String, Object>> symbolResult = new LinkedHashMap<>();

            List<Double> fastKList = calculateFastK(data, kPeriod);
            List<Double> slowKList = calculateSMA(fastKList, slowPercent);
            List<Double> slowDList = calculateSMA(slowKList, dPeriod);

            for (int i = 0; i < data.size(); i++) {
                if (i < kPeriod + dPeriod + slowPercent - 1) continue;

                String date = data.dates.get(i);
                double slowK = slowKList.get(i);
                double slowD = slowDList.get(i);

                String zone = slowK < oversold ? "OVERSOLD" :
                        slowK > overbought ? "OVERBOUGHT" : "NEUTRAL";

                String crossType = "NONE";
                if (i > 0) {
                    double prevSlowK = slowKList.get(i - 1);
                    double prevSlowD = slowDList.get(i - 1);
                    if (prevSlowK <= prevSlowD && slowK > slowD) crossType = "GOLDEN_CROSS";
                    else if (prevSlowK >= prevSlowD && slowK < slowD) crossType = "DEATH_CROSS";
                }

                Map<String, Object> osc = new LinkedHashMap<>();
                osc.put("slow_k", slowK);
                osc.put("slow_d", slowD);
                osc.put("zone", zone);
                osc.put("cross_type", crossType);
                osc.put("oversold", oversold);
                osc.put("overbought", overbought);

                symbolResult.put(date, osc);
            }

            if (!symbolResult.isEmpty()) {
                result.put(symbol, symbolResult);
            }
        }

        System.out.println("   📊 Stochastic: рассчитано для " + result.size() + " символов");
        return result;
    }

    // ===================================================================
    // TREND — НЕ ИСПОЛЬЗУЕТСЯ
    // ===================================================================

    @Override
    public boolean isTrendRequired() {
        return false;
    }

    // ===================================================================
    // LC — дивергенции + комбинирование
    // ===================================================================

    @Override
    public Map<String, Map<String, Map<String, Object>>> calculateLC(
            Map<String, DataLoadService.DailyHistory> allData,
            Map<String, Map<String, Map<String, Object>>> oscResult,
            Map<String, Map<String, String>> trendResult,
            Map<String, Object> params) {

        final int lookback = getIntParam(params, "divergence_lookback", 20);
        final String fromDate = (String) params.get("fromDate");
        final String toDate = (String) params.get("toDate");

        if (fromDate == null || toDate == null) {
            System.err.println("⚠️ Stochastic: fromDate or toDate is null");
            return Collections.emptyMap();
        }

        Map<String, Map<String, Map<String, Object>>> result = new LinkedHashMap<>();

        for (Map.Entry<String, Map<String, Map<String, Object>>> entry : oscResult.entrySet()) {
            String symbol = entry.getKey();
            Map<String, Map<String, Object>> symbolOsc = entry.getValue();
            Map<String, Map<String, Object>> symbolLC = new LinkedHashMap<>();

            List<String> dates = new ArrayList<>(symbolOsc.keySet());

            for (int i = 0; i < dates.size(); i++) {
                String date = dates.get(i);

                if (date.compareTo(fromDate) < 0 || date.compareTo(toDate) > 0) continue;

                Map<String, Object> osc = symbolOsc.get(date);

                String divergence = findDivergence(symbolOsc, allData, symbol, dates, i, lookback);

                String signal = "NONE";
                String crossType = (String) osc.get("cross_type");
                String zone = (String) osc.get("zone");

                if ("GOLDEN_CROSS".equals(crossType) && "OVERSOLD".equals(zone)) {
                    signal = "BUY";
                } else if ("DEATH_CROSS".equals(crossType) && "OVERBOUGHT".equals(zone)) {
                    signal = "SELL";
                }

                if (!"NONE".equals(divergence) && !"NONE".equals(signal)) {
                    signal = "STRONG_" + signal;
                }

                Map<String, Object> lc = new LinkedHashMap<>(osc);
                lc.put("divergence", divergence);
                lc.put("signal", signal);
                lc.put("strength", "NONE".equals(signal) ? 0.0 : 1.0);

                symbolLC.put(date, lc);
            }

            if (!symbolLC.isEmpty()) {
                result.put(symbol, symbolLC);
            }
        }

        System.out.println("   📊 Stochastic LC: рассчитано для " + result.size() + " символов");
        return result;
    }

    // ===================================================================
    // ВСПОМОГАТЕЛЬНЫЕ МЕТОДЫ
    // ===================================================================

    private List<Double> calculateFastK(DataLoadService.DailyHistory data, int kPeriod) {
        List<Double> kList = new ArrayList<>();
        for (int i = 0; i < data.size(); i++) {
            if (i < kPeriod - 1) {
                kList.add(0.0);
                continue;
            }
            double minLow = Double.MAX_VALUE;
            double maxHigh = Double.MIN_VALUE;
            for (int j = i - kPeriod + 1; j <= i; j++) {
                minLow = Math.min(minLow, data.lows.get(j));
                maxHigh = Math.max(maxHigh, data.highs.get(j));
            }
            double range = maxHigh - minLow;
            kList.add(range == 0 ? 50.0 : (data.closes.get(i) - minLow) / range * 100);
        }
        return kList;
    }

    private List<Double> calculateSMA(List<Double> values, int period) {
        List<Double> sma = new ArrayList<>();
        for (int i = 0; i < values.size(); i++) {
            if (i < period - 1) {
                sma.add(0.0);
                continue;
            }
            double sum = 0;
            for (int j = i - period + 1; j <= i; j++) {
                sum += values.get(j);
            }
            sma.add(sum / period);
        }
        return sma;
    }

    private String findDivergence(Map<String, Map<String, Object>> symbolOsc,
                                  Map<String, DataLoadService.DailyHistory> allData,
                                  String symbol,
                                  List<String> dates,
                                  int currentIdx,
                                  int lookback) {

        if (currentIdx < lookback) return "NONE";

        int startIdx = currentIdx - lookback;
        DataLoadService.DailyHistory data = allData.get(symbol);
        if (data == null) return "NONE";

        // Бычья дивергенция
        double minPrice = Double.MAX_VALUE;
        int minPriceIdx = -1;
        double maxD = Double.MIN_VALUE;
        int maxDIdx = -1;

        for (int i = startIdx; i <= currentIdx; i++) {
            String date = dates.get(i);
            int dataIdx = data.dates.indexOf(date);
            if (dataIdx == -1) continue;

            double price = data.closes.get(dataIdx);
            double d = ((Number) symbolOsc.get(date).get("slow_d")).doubleValue();

            if (price < minPrice) {
                minPrice = price;
                minPriceIdx = i;
            }
            if (d > maxD) {
                maxD = d;
                maxDIdx = i;
            }
        }

        if (minPriceIdx != -1 && maxDIdx != -1 && minPriceIdx != maxDIdx) {
            double prevMinPrice = Double.MAX_VALUE;
            int prevMinPriceIdx = -1;
            double prevMaxD = Double.MIN_VALUE;
            int prevMaxDIdx = -1;

            for (int i = startIdx; i < Math.min(minPriceIdx, maxDIdx); i++) {
                String date = dates.get(i);
                int dataIdx = data.dates.indexOf(date);
                if (dataIdx == -1) continue;

                double price = data.closes.get(dataIdx);
                double d = ((Number) symbolOsc.get(date).get("slow_d")).doubleValue();

                if (price < prevMinPrice) {
                    prevMinPrice = price;
                    prevMinPriceIdx = i;
                }
                if (d > prevMaxD) {
                    prevMaxD = d;
                    prevMaxDIdx = i;
                }
            }

            if (prevMinPriceIdx != -1 && prevMaxDIdx != -1) {
                if (minPrice < prevMinPrice && maxD > prevMaxD) {
                    return "BULLISH";
                }
            }
        }

        // Медвежья дивергенция
        double maxPrice = Double.MIN_VALUE;
        int maxPriceIdx = -1;
        double minD = Double.MAX_VALUE;
        int minDIdx = -1;

        for (int i = startIdx; i <= currentIdx; i++) {
            String date = dates.get(i);
            int dataIdx = data.dates.indexOf(date);
            if (dataIdx == -1) continue;

            double price = data.closes.get(dataIdx);
            double d = ((Number) symbolOsc.get(date).get("slow_d")).doubleValue();

            if (price > maxPrice) {
                maxPrice = price;
                maxPriceIdx = i;
            }
            if (d < minD) {
                minD = d;
                minDIdx = i;
            }
        }

        if (maxPriceIdx != -1 && minDIdx != -1 && maxPriceIdx != minDIdx) {
            double prevMaxPrice = Double.MIN_VALUE;
            int prevMaxPriceIdx = -1;
            double prevMinD = Double.MAX_VALUE;
            int prevMinDIdx = -1;

            for (int i = startIdx; i < Math.min(maxPriceIdx, minDIdx); i++) {
                String date = dates.get(i);
                int dataIdx = data.dates.indexOf(date);
                if (dataIdx == -1) continue;

                double price = data.closes.get(dataIdx);
                double d = ((Number) symbolOsc.get(date).get("slow_d")).doubleValue();

                if (price > prevMaxPrice) {
                    prevMaxPrice = price;
                    prevMaxPriceIdx = i;
                }
                if (d < prevMinD) {
                    prevMinD = d;
                    prevMinDIdx = i;
                }
            }

            if (prevMaxPriceIdx != -1 && prevMinDIdx != -1) {
                if (maxPrice > prevMaxPrice && minD < prevMinD) {
                    return "BEARISH";
                }
            }
        }

        return "NONE";
    }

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