package com.example.Univers.strategy.rsi;

import com.example.Univers.service.DataLoadService;
import com.example.Univers.strategy.Strategy;
import org.springframework.stereotype.Component;

import java.util.*;

@Component
public class RSIStrategy implements Strategy {

    private final Map<String, String> sqlCache = new HashMap<>();

    @Override
    public String getName() {
        return "rsi";
    }

    // ===================================================================
    // OSCELYTOR — Java (EMA, Уайлдер)
    // ===================================================================

    @Override
    public boolean isOscelytorRequired() {
        return true;
    }

    @Override
    public Map<String, Map<String, Map<String, Object>>> calculateOscelytorJava(
            Map<String, DataLoadService.DailyHistory> allData,
            Map<String, Object> params) {

        final int period = getIntParam(params, "rsi_period", 14);
        final double oversold = getDoubleParam(params, "oversold", 30.0);
        final double overbought = getDoubleParam(params, "overbought", 70.0);

        Map<String, Map<String, Map<String, Object>>> result = new LinkedHashMap<>();

        for (Map.Entry<String, DataLoadService.DailyHistory> entry : allData.entrySet()) {
            String symbol = entry.getKey();
            DataLoadService.DailyHistory data = entry.getValue();

            if (data.size() < period + 1) continue;

            Map<String, Map<String, Object>> symbolResult = new LinkedHashMap<>();

            List<Double> rsiList = calculateRSI(data.closes, period);

            for (int i = period; i < data.size(); i++) {
                String date = data.dates.get(i);
                double rsi = rsiList.get(i);

                String zone = rsi < oversold ? "OVERSOLD" :
                        rsi > overbought ? "OVERBOUGHT" : "NEUTRAL";

                boolean crossedAboveCenter = false;
                boolean crossedBelowCenter = false;
                if (i > 0) {
                    double prevRsi = rsiList.get(i - 1);
                    crossedAboveCenter = prevRsi <= 50 && rsi > 50;
                    crossedBelowCenter = prevRsi >= 50 && rsi < 50;
                }

                String signal = "NONE";
                if ("OVERSOLD".equals(zone) || crossedAboveCenter) signal = "BUY";
                else if ("OVERBOUGHT".equals(zone) || crossedBelowCenter) signal = "SELL";

                Map<String, Object> osc = new LinkedHashMap<>();
                osc.put("rsi", rsi);
                osc.put("zone", zone);
                osc.put("crossed_above_center", crossedAboveCenter);
                osc.put("crossed_below_center", crossedBelowCenter);
                osc.put("signal", signal);

                symbolResult.put(date, osc);
            }

            if (!symbolResult.isEmpty()) {
                result.put(symbol, symbolResult);
            }
        }

        System.out.println("   📊 RSI: рассчитано для " + result.size() + " символов");
        return result;
    }

    // ===================================================================
    // TREND — SQL (close > MA200)
    // ===================================================================

    @Override
    public boolean isTrendRequired() {
        return true;
    }

    @Override
    public String getTrendSQL(Map<String, Object> params) {
        final int maPeriod = getIntParam(params, "trend_ma_period", 200);

        String fromDate = (String) params.get("fromDate");
        String toDate = (String) params.get("toDate");

        if (fromDate == null || toDate == null) {
            throw new IllegalArgumentException("fromDate and toDate must be provided in params");
        }

        @SuppressWarnings("unchecked")
        List<String> instruments = (List<String>) params.get("instruments");
        if (instruments == null || instruments.isEmpty()) {
            instruments = List.of("ALL");
        }
        final String instrumentsStr = String.join("','", instruments);

        String startDate = fromDate;
        try {
            java.time.LocalDate start = java.time.LocalDate.parse(fromDate);
            start = start.minusDays(maPeriod + 1);
            startDate = start.toString();
        } catch (Exception ignored) {}
        final String finalStartDate = startDate;
        final String finalToDate = toDate;

        final String key = "rsi_trend_" + maPeriod + "_" + instrumentsStr.hashCode();
        return sqlCache.computeIfAbsent(key, k ->
                String.format("""
                WITH ma_calc AS (
                    SELECT 
                        symbol, 
                        date,
                        close,
                        avg(close) OVER (PARTITION BY symbol ORDER BY date ROWS BETWEEN %d PRECEDING AND CURRENT ROW) as ma
                    FROM daily_candles
                    WHERE symbol IN ('%s')
                      AND date >= '%s' AND date <= '%s'
                )
                SELECT 
                    symbol, 
                    date,
                    CASE 
                        WHEN close > ma THEN 'BULLISH'
                        WHEN close < ma THEN 'BEARISH'
                        ELSE 'NEUTRAL'
                    END as trend
                FROM ma_calc
                ORDER BY symbol, date
                """, maPeriod - 1, instrumentsStr, finalStartDate, finalToDate)
        );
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
            System.err.println("⚠️ RSI: fromDate or toDate is null");
            return Collections.emptyMap();
        }

        Map<String, Map<String, Map<String, Object>>> result = new LinkedHashMap<>();

        for (Map.Entry<String, Map<String, Map<String, Object>>> entry : oscResult.entrySet()) {
            String symbol = entry.getKey();
            Map<String, Map<String, Object>> symbolOsc = entry.getValue();
            Map<String, String> symbolTrendMap = trendResult.get(symbol);
            Map<String, Map<String, Object>> symbolLC = new LinkedHashMap<>();

            List<String> dates = new ArrayList<>(symbolOsc.keySet());

            for (int i = 0; i < dates.size(); i++) {
                String date = dates.get(i);

                if (date.compareTo(fromDate) < 0 || date.compareTo(toDate) > 0) continue;

                Map<String, Object> osc = symbolOsc.get(date);
                String trend = symbolTrendMap != null ? symbolTrendMap.getOrDefault(date, "NEUTRAL") : "NEUTRAL";

                String divergence = findDivergence(symbolOsc, allData, symbol, dates, i, lookback);

                String signal = (String) osc.get("signal");
                if ("NONE".equals(signal) && "BULLISH".equals(trend)) {
                    signal = "BUY";
                } else if ("NONE".equals(signal) && "BEARISH".equals(trend)) {
                    signal = "SELL";
                }

                if (!"NONE".equals(divergence) && !"NONE".equals(signal)) {
                    signal = "STRONG_" + signal;
                }

                Map<String, Object> lc = new LinkedHashMap<>(osc);
                lc.put("trend", trend);
                lc.put("divergence", divergence);
                lc.put("signal", signal);
                lc.put("strength", "NONE".equals(signal) ? 0.0 : 1.0);

                symbolLC.put(date, lc);
            }

            if (!symbolLC.isEmpty()) {
                result.put(symbol, symbolLC);
            }
        }

        System.out.println("   📊 RSI LC: рассчитано для " + result.size() + " символов");
        return result;
    }

    // ===================================================================
    // ВСПОМОГАТЕЛЬНЫЕ МЕТОДЫ
    // ===================================================================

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
        double maxRsi = Double.MIN_VALUE;
        int maxRsiIdx = -1;

        for (int i = startIdx; i <= currentIdx; i++) {
            String date = dates.get(i);
            int dataIdx = data.dates.indexOf(date);
            if (dataIdx == -1) continue;

            double price = data.closes.get(dataIdx);
            double rsi = ((Number) symbolOsc.get(date).get("rsi")).doubleValue();

            if (price < minPrice) {
                minPrice = price;
                minPriceIdx = i;
            }
            if (rsi > maxRsi) {
                maxRsi = rsi;
                maxRsiIdx = i;
            }
        }

        if (minPriceIdx != -1 && maxRsiIdx != -1 && minPriceIdx != maxRsiIdx) {
            double prevMinPrice = Double.MAX_VALUE;
            int prevMinPriceIdx = -1;
            double prevMaxRsi = Double.MIN_VALUE;
            int prevMaxRsiIdx = -1;

            for (int i = startIdx; i < Math.min(minPriceIdx, maxRsiIdx); i++) {
                String date = dates.get(i);
                int dataIdx = data.dates.indexOf(date);
                if (dataIdx == -1) continue;

                double price = data.closes.get(dataIdx);
                double rsi = ((Number) symbolOsc.get(date).get("rsi")).doubleValue();

                if (price < prevMinPrice) {
                    prevMinPrice = price;
                    prevMinPriceIdx = i;
                }
                if (rsi > prevMaxRsi) {
                    prevMaxRsi = rsi;
                    prevMaxRsiIdx = i;
                }
            }

            if (prevMinPriceIdx != -1 && prevMaxRsiIdx != -1) {
                if (minPrice < prevMinPrice && maxRsi > prevMaxRsi) {
                    return "BULLISH";
                }
            }
        }

        // Медвежья дивергенция
        double maxPrice = Double.MIN_VALUE;
        int maxPriceIdx = -1;
        double minRsi = Double.MAX_VALUE;
        int minRsiIdx = -1;

        for (int i = startIdx; i <= currentIdx; i++) {
            String date = dates.get(i);
            int dataIdx = data.dates.indexOf(date);
            if (dataIdx == -1) continue;

            double price = data.closes.get(dataIdx);
            double rsi = ((Number) symbolOsc.get(date).get("rsi")).doubleValue();

            if (price > maxPrice) {
                maxPrice = price;
                maxPriceIdx = i;
            }
            if (rsi < minRsi) {
                minRsi = rsi;
                minRsiIdx = i;
            }
        }

        if (maxPriceIdx != -1 && minRsiIdx != -1 && maxPriceIdx != minRsiIdx) {
            double prevMaxPrice = Double.MIN_VALUE;
            int prevMaxPriceIdx = -1;
            double prevMinRsi = Double.MAX_VALUE;
            int prevMinRsiIdx = -1;

            for (int i = startIdx; i < Math.min(maxPriceIdx, minRsiIdx); i++) {
                String date = dates.get(i);
                int dataIdx = data.dates.indexOf(date);
                if (dataIdx == -1) continue;

                double price = data.closes.get(dataIdx);
                double rsi = ((Number) symbolOsc.get(date).get("rsi")).doubleValue();

                if (price > prevMaxPrice) {
                    prevMaxPrice = price;
                    prevMaxPriceIdx = i;
                }
                if (rsi < prevMinRsi) {
                    prevMinRsi = rsi;
                    prevMinRsiIdx = i;
                }
            }

            if (prevMaxPriceIdx != -1 && prevMinRsiIdx != -1) {
                if (maxPrice > prevMaxPrice && minRsi < prevMinRsi) {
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