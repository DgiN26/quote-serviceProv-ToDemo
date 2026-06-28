package com.example.Univers.strategy.keltner;

import com.example.Univers.service.DataLoadService;
import com.example.Univers.strategy.Strategy;
import org.springframework.stereotype.Component;

import java.util.*;

@Component
public class KeltnerStrategy implements Strategy {

    private final Map<String, String> sqlCache = new HashMap<>();

    @Override
    public String getName() {
        return "keltner";
    }

    @Override
    public boolean isOscelytorRequired() {
        return true;
    }

    @Override
    public String getOscelytorSQL(Map<String, Object> params) {
        final int period = getIntParam(params, "kc_period", 20);
        final double multiplier = getDoubleParam(params, "kc_multiplier", 1.5);
        final int atrPeriod = getIntParam(params, "atr_period", 20);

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
            start = start.minusDays(Math.max(period, atrPeriod) + 1);
            startDate = start.toString();
        } catch (Exception ignored) {}
        final String finalStartDate = startDate;
        final String finalToDate = toDate;

        final String key = "keltner_" + period + "_" + multiplier + "_" + atrPeriod + "_" + instrumentsStr.hashCode();
        return sqlCache.computeIfAbsent(key, k ->
                String.format("""
                WITH atr_calc AS (
                    SELECT 
                        symbol, date,
                        avg(tr) OVER (PARTITION BY symbol ORDER BY date ROWS BETWEEN %d PRECEDING AND CURRENT ROW) as atr
                    FROM (
                        SELECT 
                            symbol, date,
                            greatest(high - low, 
                                     abs(high - lagInFrame(close, 1, close) OVER (PARTITION BY symbol ORDER BY date)), 
                                     abs(low - lagInFrame(close, 1, close) OVER (PARTITION BY symbol ORDER BY date))) as tr
                        FROM daily_candles
                        WHERE symbol IN ('%s')
                          AND date >= '%s' AND date <= '%s'
                    )
                )
                SELECT 
                    c.symbol, 
                    c.date,
                    avg(c.close) OVER (PARTITION BY c.symbol ORDER BY c.date ROWS BETWEEN %d PRECEDING AND CURRENT ROW) as middle,
                    a.atr,
                    avg(c.close) OVER (PARTITION BY c.symbol ORDER BY c.date ROWS BETWEEN %d PRECEDING AND CURRENT ROW) + %f * a.atr as upper,
                    avg(c.close) OVER (PARTITION BY c.symbol ORDER BY c.date ROWS BETWEEN %d PRECEDING AND CURRENT ROW) - %f * a.atr as lower
                FROM daily_candles c
                JOIN atr_calc a ON c.symbol = a.symbol AND c.date = a.date
                WHERE c.symbol IN ('%s')
                  AND c.date >= '%s' AND c.date <= '%s'
                ORDER BY c.symbol, c.date
                """,
                        atrPeriod - 1,
                        instrumentsStr, finalStartDate, finalToDate,
                        period - 1,
                        period - 1, multiplier,
                        period - 1, multiplier,
                        instrumentsStr, finalStartDate, finalToDate)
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

        final int period = getIntParam(params, "kc_period", 20);
        final String fromDate = (String) params.get("fromDate");
        final String toDate = (String) params.get("toDate");

        if (fromDate == null || toDate == null) {
            System.err.println("⚠️ Keltner: fromDate or toDate is null");
            return Collections.emptyMap();
        }

        Map<String, Map<String, Map<String, Object>>> result = new LinkedHashMap<>();

        for (Map.Entry<String, Map<String, Map<String, Object>>> entry : oscResult.entrySet()) {
            String symbol = entry.getKey();
            Map<String, Map<String, Object>> symbolOsc = entry.getValue();
            Map<String, Map<String, Object>> symbolLC = new LinkedHashMap<>();

            DataLoadService.DailyHistory data = allData.get(symbol);
            if (data == null || data.size() < period) continue;

            for (Map.Entry<String, Map<String, Object>> oscEntry : symbolOsc.entrySet()) {
                String date = oscEntry.getKey();

                if (date.compareTo(fromDate) < 0 || date.compareTo(toDate) > 0) continue;

                Map<String, Object> osc = oscEntry.getValue();

                int dataIdx = data.dates.indexOf(date);
                if (dataIdx == -1 || dataIdx < period) continue;

                double close = data.closes.get(dataIdx);
                double upper = ((Number) osc.get("upper")).doubleValue();
                double lower = ((Number) osc.get("lower")).doubleValue();
                double middle = ((Number) osc.get("middle")).doubleValue();

                String signal = "NONE";
                if (close > upper) signal = "SELL";
                else if (close < lower) signal = "BUY";

                Map<String, Object> lc = new LinkedHashMap<>(osc);
                lc.put("signal", signal);
                lc.put("strength", "NONE".equals(signal) ? 0.0 : 1.0);
                lc.put("close", close);

                symbolLC.put(date, lc);
            }

            if (!symbolLC.isEmpty()) {
                result.put(symbol, symbolLC);
            }
        }

        System.out.println("   📊 Keltner LC: рассчитано для " + result.size() + " символов");
        return result;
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