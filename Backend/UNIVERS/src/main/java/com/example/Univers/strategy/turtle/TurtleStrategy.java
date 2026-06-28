package com.example.Univers.strategy.turtle;

import com.example.Univers.service.DataLoadService;
import com.example.Univers.strategy.Strategy;
import org.springframework.stereotype.Component;

import java.util.*;

@Component
public class TurtleStrategy implements Strategy {

    private final Map<String, String> sqlCache = new HashMap<>();

    @Override
    public String getName() {
        return "turtle";
    }

    @Override
    public boolean isOscelytorRequired() {
        return false;
    }

    @Override
    public boolean isTrendRequired() {
        return true;
    }

    @Override
    public String getTrendSQL(Map<String, Object> params) {
        final int entryPeriod = getIntParam(params, "system1_entry", 20);
        final int exitPeriod = getIntParam(params, "system1_exit", 10);
        final int entryPeriod2 = getIntParam(params, "system2_entry", 55);
        final int exitPeriod2 = getIntParam(params, "system2_exit", 20);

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
            start = start.minusDays(Math.max(entryPeriod, entryPeriod2) + 1);
            startDate = start.toString();
        } catch (Exception ignored) {}
        final String finalStartDate = startDate;
        final String finalToDate = toDate;

        final String key = "turtle_" + entryPeriod + "_" + exitPeriod + "_" + entryPeriod2 + "_" + exitPeriod2 + "_" + instrumentsStr.hashCode();
        return sqlCache.computeIfAbsent(key, k ->
                String.format("""
                SELECT 
                    symbol, 
                    date,
                    close,
                    max(high) OVER (PARTITION BY symbol ORDER BY date ROWS BETWEEN %d PRECEDING AND CURRENT ROW) as high_entry,
                    min(low) OVER (PARTITION BY symbol ORDER BY date ROWS BETWEEN %d PRECEDING AND CURRENT ROW) as low_entry,
                    max(high) OVER (PARTITION BY symbol ORDER BY date ROWS BETWEEN %d PRECEDING AND CURRENT ROW) as high_exit,
                    min(low) OVER (PARTITION BY symbol ORDER BY date ROWS BETWEEN %d PRECEDING AND CURRENT ROW) as low_exit,
                    max(high) OVER (PARTITION BY symbol ORDER BY date ROWS BETWEEN %d PRECEDING AND CURRENT ROW) as high_entry2,
                    min(low) OVER (PARTITION BY symbol ORDER BY date ROWS BETWEEN %d PRECEDING AND CURRENT ROW) as low_entry2,
                    max(high) OVER (PARTITION BY symbol ORDER BY date ROWS BETWEEN %d PRECEDING AND CURRENT ROW) as high_exit2,
                    min(low) OVER (PARTITION BY symbol ORDER BY date ROWS BETWEEN %d PRECEDING AND CURRENT ROW) as low_exit2,
                    CASE 
                        WHEN close > max(high) OVER (PARTITION BY symbol ORDER BY date ROWS BETWEEN %d PRECEDING AND CURRENT ROW) THEN 'BUY'
                        WHEN close < min(low) OVER (PARTITION BY symbol ORDER BY date ROWS BETWEEN %d PRECEDING AND CURRENT ROW) THEN 'SELL'
                        ELSE 'NONE'
                    END as signal
                FROM daily_candles
                WHERE symbol IN ('%s')
                  AND date >= '%s' AND date <= '%s'
                ORDER BY symbol, date
                """,
                        entryPeriod - 1, entryPeriod - 1,
                        exitPeriod - 1, exitPeriod - 1,
                        entryPeriod2 - 1, entryPeriod2 - 1,
                        exitPeriod2 - 1, exitPeriod2 - 1,
                        entryPeriod - 1, entryPeriod - 1,
                        instrumentsStr, finalStartDate, finalToDate)
        );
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
            System.err.println("⚠️ Turtle: fromDate or toDate is null");
            return Collections.emptyMap();
        }

        Map<String, Map<String, Map<String, Object>>> result = new LinkedHashMap<>();

        if (trendResult == null || trendResult.isEmpty()) {
            return result;
        }

        for (Map.Entry<String, Map<String, String>> entry : trendResult.entrySet()) {
            String symbol = entry.getKey();
            Map<String, String> symbolTrend = entry.getValue();
            Map<String, Map<String, Object>> symbolLC = new LinkedHashMap<>();

            for (Map.Entry<String, String> trendEntry : symbolTrend.entrySet()) {
                String date = trendEntry.getKey();

                if (date.compareTo(fromDate) < 0 || date.compareTo(toDate) > 0) continue;

                String signal = trendEntry.getValue();

                Map<String, Object> lc = new LinkedHashMap<>();
                lc.put("signal", signal != null ? signal : "NONE");
                lc.put("strength", "NONE".equals(signal) ? 0.0 : 1.0);

                symbolLC.put(date, lc);
            }

            if (!symbolLC.isEmpty()) {
                result.put(symbol, symbolLC);
            }
        }

        System.out.println("   📊 Turtle LC: рассчитано для " + result.size() + " символов");
        return result;
    }

    private int getIntParam(Map<String, Object> params, String key, int defaultValue) {
        if (params == null || !params.containsKey(key)) return defaultValue;
        Object value = params.get(key);
        if (value instanceof Number) return ((Number) value).intValue();
        try { return Integer.parseInt(value.toString()); } catch (NumberFormatException e) { return defaultValue; }
    }
}