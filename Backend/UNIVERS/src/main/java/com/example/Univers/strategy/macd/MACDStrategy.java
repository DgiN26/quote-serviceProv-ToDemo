package com.example.Univers.strategy.macd;

import com.example.Univers.service.DataLoadService;
import com.example.Univers.strategy.Strategy;
import org.springframework.stereotype.Component;

import java.util.*;

@Component
public class MACDStrategy implements Strategy {

    private final Map<String, String> sqlCache = new HashMap<>();

    @Override
    public String getName() {
        return "macd";
    }

    // ===================================================================
    // OSCELYTOR — Java (EMA)
    // ===================================================================

    @Override
    public boolean isOscelytorRequired() {
        return true;
    }

    @Override
    public Map<String, Map<String, Map<String, Object>>> calculateOscelytorJava(
            Map<String, DataLoadService.DailyHistory> allData,
            Map<String, Object> params) {

        final int fastPeriod = getIntParam(params, "fast_period", 12);
        final int slowPeriod = getIntParam(params, "slow_period", 26);
        final int signalPeriod = getIntParam(params, "signal_period", 9);

        Map<String, Map<String, Map<String, Object>>> result = new LinkedHashMap<>();

        for (Map.Entry<String, DataLoadService.DailyHistory> entry : allData.entrySet()) {
            String symbol = entry.getKey();
            DataLoadService.DailyHistory data = entry.getValue();

            if (data.size() < slowPeriod + signalPeriod) continue;

            Map<String, Map<String, Object>> symbolResult = new LinkedHashMap<>();

            List<Double> emaFast = calculateEMA(data.closes, fastPeriod);
            List<Double> emaSlow = calculateEMA(data.closes, slowPeriod);

            List<Double> macdList = new ArrayList<>();
            for (int i = 0; i < data.size(); i++) {
                if (i < emaFast.size() && i < emaSlow.size()) {
                    macdList.add(emaFast.get(i) - emaSlow.get(i));
                } else {
                    macdList.add(0.0);
                }
            }

            List<Double> signalList = calculateEMA(macdList, signalPeriod);

            for (int i = slowPeriod + signalPeriod - 1; i < data.size(); i++) {
                String date = data.dates.get(i);
                double macdLine = macdList.get(i);
                double signalLine = signalList.get(i);
                double histogram = macdLine - signalLine;

                boolean crossedAbove = false;
                boolean crossedBelow = false;
                if (i > 0 && i < macdList.size() && i < signalList.size()) {
                    double prevMacd = macdList.get(i - 1);
                    double prevSignal = signalList.get(i - 1);
                    crossedAbove = prevMacd <= prevSignal && macdLine > signalLine;
                    crossedBelow = prevMacd >= prevSignal && macdLine < signalLine;
                }

                String signal = "NONE";
                if (crossedAbove) signal = "BUY";
                else if (crossedBelow) signal = "SELL";

                Map<String, Object> osc = new LinkedHashMap<>();
                osc.put("macd_line", macdLine);
                osc.put("signal_line", signalLine);
                osc.put("histogram", histogram);
                osc.put("crossed_above", crossedAbove);
                osc.put("crossed_below", crossedBelow);
                osc.put("signal", signal);

                symbolResult.put(date, osc);
            }

            if (!symbolResult.isEmpty()) {
                result.put(symbol, symbolResult);
            }
        }

        System.out.println("   📊 MACD: рассчитано для " + result.size() + " символов");
        return result;
    }

    // ===================================================================
    // TREND — SQL (close vs SMA)
    // ===================================================================

    @Override
    public boolean isTrendRequired() {
        return true;
    }

    @Override
    public String getTrendSQL(Map<String, Object> params) {
        final int trendPeriod = getIntParam(params, "trend_period", 4);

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
            start = start.minusDays(trendPeriod + 1);
            startDate = start.toString();
        } catch (Exception ignored) {}
        final String finalStartDate = startDate;
        final String finalToDate = toDate;

        final String key = "macd_trend_" + trendPeriod + "_" + instrumentsStr.hashCode();
        return sqlCache.computeIfAbsent(key, k ->
                String.format("""
                WITH ma_calc AS (
                    SELECT 
                        symbol, 
                        date,
                        close,
                        avg(close) OVER (PARTITION BY symbol ORDER BY date ROWS BETWEEN %d PRECEDING AND CURRENT ROW) as sma
                    FROM daily_candles
                    WHERE symbol IN ('%s')
                      AND date >= '%s' AND date <= '%s'
                )
                SELECT 
                    symbol, 
                    date,
                    CASE 
                        WHEN close > sma THEN 'BULLISH'
                        WHEN close < sma THEN 'BEARISH'
                        ELSE 'NEUTRAL'
                    END as trend
                FROM ma_calc
                ORDER BY symbol, date
                """, trendPeriod - 1, instrumentsStr, finalStartDate, finalToDate)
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
            System.err.println("⚠️ MACD: fromDate or toDate is null");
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

                String signal = "NONE";
                String macdSignal = (String) osc.get("signal");
                if (!"NONE".equals(macdSignal)) {
                    signal = macdSignal;
                } else if (!"NONE".equals(divergence)) {
                    signal = "BULLISH".equals(divergence) ? "BUY" : "SELL";
                } else if ("BULLISH".equals(trend)) {
                    signal = "BUY";
                } else if ("BEARISH".equals(trend)) {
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

        System.out.println("   📊 MACD LC: рассчитано для " + result.size() + " символов");
        return result;
    }

    // ===================================================================
    // ВСПОМОГАТЕЛЬНЫЕ МЕТОДЫ
    // ===================================================================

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
        double maxMacd = Double.MIN_VALUE;
        int maxMacdIdx = -1;

        for (int i = startIdx; i <= currentIdx; i++) {
            String date = dates.get(i);
            int dataIdx = data.dates.indexOf(date);
            if (dataIdx == -1) continue;

            double price = data.closes.get(dataIdx);
            double macdLine = ((Number) symbolOsc.get(date).get("macd_line")).doubleValue();

            if (price < minPrice) {
                minPrice = price;
                minPriceIdx = i;
            }
            if (macdLine > maxMacd) {
                maxMacd = macdLine;
                maxMacdIdx = i;
            }
        }

        if (minPriceIdx != -1 && maxMacdIdx != -1 && minPriceIdx != maxMacdIdx) {
            double prevMinPrice = Double.MAX_VALUE;
            int prevMinPriceIdx = -1;
            double prevMaxMacd = Double.MIN_VALUE;
            int prevMaxMacdIdx = -1;

            for (int i = startIdx; i < Math.min(minPriceIdx, maxMacdIdx); i++) {
                String date = dates.get(i);
                int dataIdx = data.dates.indexOf(date);
                if (dataIdx == -1) continue;

                double price = data.closes.get(dataIdx);
                double macdLine = ((Number) symbolOsc.get(date).get("macd_line")).doubleValue();

                if (price < prevMinPrice) {
                    prevMinPrice = price;
                    prevMinPriceIdx = i;
                }
                if (macdLine > prevMaxMacd) {
                    prevMaxMacd = macdLine;
                    prevMaxMacdIdx = i;
                }
            }

            if (prevMinPriceIdx != -1 && prevMaxMacdIdx != -1) {
                if (minPrice < prevMinPrice && maxMacd > prevMaxMacd) {
                    return "BULLISH";
                }
            }
        }

        // Медвежья дивергенция
        double maxPrice = Double.MIN_VALUE;
        int maxPriceIdx = -1;
        double minMacd = Double.MAX_VALUE;
        int minMacdIdx = -1;

        for (int i = startIdx; i <= currentIdx; i++) {
            String date = dates.get(i);
            int dataIdx = data.dates.indexOf(date);
            if (dataIdx == -1) continue;

            double price = data.closes.get(dataIdx);
            double macdLine = ((Number) symbolOsc.get(date).get("macd_line")).doubleValue();

            if (price > maxPrice) {
                maxPrice = price;
                maxPriceIdx = i;
            }
            if (macdLine < minMacd) {
                minMacd = macdLine;
                minMacdIdx = i;
            }
        }

        if (maxPriceIdx != -1 && minMacdIdx != -1 && maxPriceIdx != minMacdIdx) {
            double prevMaxPrice = Double.MIN_VALUE;
            int prevMaxPriceIdx = -1;
            double prevMinMacd = Double.MAX_VALUE;
            int prevMinMacdIdx = -1;

            for (int i = startIdx; i < Math.min(maxPriceIdx, minMacdIdx); i++) {
                String date = dates.get(i);
                int dataIdx = data.dates.indexOf(date);
                if (dataIdx == -1) continue;

                double price = data.closes.get(dataIdx);
                double macdLine = ((Number) symbolOsc.get(date).get("macd_line")).doubleValue();

                if (price > prevMaxPrice) {
                    prevMaxPrice = price;
                    prevMaxPriceIdx = i;
                }
                if (macdLine < prevMinMacd) {
                    prevMinMacd = macdLine;
                    prevMinMacdIdx = i;
                }
            }

            if (prevMaxPriceIdx != -1 && prevMinMacdIdx != -1) {
                if (maxPrice > prevMaxPrice && minMacd < prevMinMacd) {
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
}