package com.example.Univers.strategy.ma_cross;

import com.example.Univers.service.DataLoadService;
import com.example.Univers.strategy.Strategy;
import org.springframework.stereotype.Component;

import java.util.*;

@Component
public class MACrossStrategy implements Strategy {

    private final Map<String, String> sqlCache = new HashMap<>();

    @Override
    public String getName() {
        return "ma_cross";
    }

    @Override
    public boolean isOscelytorRequired() {
        return true;
    }

    @Override
    public String getOscelytorSQL(Map<String, Object> params) {
        final int fastPeriod = getIntParam(params, "fast_period", 10);
        final int slowPeriod = getIntParam(params, "slow_period", 40);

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
            start = start.minusDays(slowPeriod + 1);
            startDate = start.toString();
        } catch (Exception ignored) {}
        final String finalStartDate = startDate;
        final String finalToDate = toDate;

        final String key = "ma_cross_" + fastPeriod + "_" + slowPeriod + "_" + instrumentsStr.hashCode();
        return sqlCache.computeIfAbsent(key, k ->
                String.format("""
                WITH ma_fast AS (
                    SELECT 
                        symbol, 
                        date,
                        avg(close) OVER (PARTITION BY symbol ORDER BY date ROWS BETWEEN %d PRECEDING AND CURRENT ROW) as ma_fast
                    FROM daily_candles
                    WHERE symbol IN ('%s')
                      AND date >= '%s' AND date <= '%s'
                ),
                ma_slow AS (
                    SELECT 
                        symbol, 
                        date,
                        avg(close) OVER (PARTITION BY symbol ORDER BY date ROWS BETWEEN %d PRECEDING AND CURRENT ROW) as ma_slow
                    FROM daily_candles
                    WHERE symbol IN ('%s')
                      AND date >= '%s' AND date <= '%s'
                )
                SELECT 
                    f.symbol, 
                    f.date,
                    f.ma_fast,
                    s.ma_slow,
                    lagInFrame(f.ma_fast, 1, 0) OVER (PARTITION BY f.symbol ORDER BY f.date) as prev_ma_fast,
                    lagInFrame(s.ma_slow, 1, 0) OVER (PARTITION BY s.symbol ORDER BY s.date) as prev_ma_slow
                FROM ma_fast f
                JOIN ma_slow s ON f.symbol = s.symbol AND f.date = s.date
                ORDER BY f.symbol, f.date
                """,
                        fastPeriod - 1, instrumentsStr, finalStartDate, finalToDate,
                        slowPeriod - 1, instrumentsStr, finalStartDate, finalToDate)
        );
    }

    @Override
    public boolean isTrendRequired() {
        return false;
    }

    @Override
    public Map<String, Map<String, Map<String, Object>>> calculateLC(
            Map<String, DataLoadService.DailyHistory> allData,
            Map<String, Map<String, Map<String, Object>>> oscResult,
            Map<String, Map<String, String>> trendResult,
            Map<String, Object> params) {

        final String fromDate = (String) params.get("fromDate");
        final String toDate = (String) params.get("toDate");

        if (fromDate == null || toDate == null) {
            System.err.println("⚠️ MA Cross: fromDate or toDate is null");
            return Collections.emptyMap();
        }

        Map<String, Map<String, Map<String, Object>>> result = new LinkedHashMap<>();

        for (Map.Entry<String, Map<String, Map<String, Object>>> entry : oscResult.entrySet()) {
            String symbol = entry.getKey();
            Map<String, Map<String, Object>> symbolOsc = entry.getValue();
            Map<String, Map<String, Object>> symbolLC = new LinkedHashMap<>();

            for (Map.Entry<String, Map<String, Object>> oscEntry : symbolOsc.entrySet()) {
                String date = oscEntry.getKey();

                if (date.compareTo(fromDate) < 0 || date.compareTo(toDate) > 0) continue;

                Map<String, Object> osc = oscEntry.getValue();

                double maFast = ((Number) osc.get("ma_fast")).doubleValue();
                double maSlow = ((Number) osc.get("ma_slow")).doubleValue();
                double prevMaFast = ((Number) osc.get("prev_ma_fast")).doubleValue();
                double prevMaSlow = ((Number) osc.get("prev_ma_slow")).doubleValue();

                String crossType = "NONE";
                if (prevMaFast <= prevMaSlow && maFast > maSlow) {
                    crossType = "GOLDEN_CROSS";
                } else if (prevMaFast >= prevMaSlow && maFast < maSlow) {
                    crossType = "DEATH_CROSS";
                }

                String signal = "NONE";
                if ("GOLDEN_CROSS".equals(crossType)) signal = "BUY";
                else if ("DEATH_CROSS".equals(crossType)) signal = "SELL";

                Map<String, Object> lc = new LinkedHashMap<>(osc);
                lc.put("cross_type", crossType);
                lc.put("signal", signal);
                lc.put("strength", "NONE".equals(signal) ? 0.0 : 1.0);

                symbolLC.put(date, lc);
            }

            if (!symbolLC.isEmpty()) {
                result.put(symbol, symbolLC);
            }
        }

        System.out.println("   📊 MA Cross LC: рассчитано для " + result.size() + " символов");
        return result;
    }

    private int getIntParam(Map<String, Object> params, String key, int defaultValue) {
        if (params == null || !params.containsKey(key)) return defaultValue;
        Object value = params.get(key);
        if (value instanceof Number) return ((Number) value).intValue();
        try { return Integer.parseInt(value.toString()); } catch (NumberFormatException e) { return defaultValue; }
    }
}