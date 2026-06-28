package com.example.Univers.strategy.bollinger;

import com.example.Univers.service.DataLoadService;
import com.example.Univers.strategy.Strategy;
import org.springframework.stereotype.Component;

import java.util.*;

@Component
public class BollingerStrategy implements Strategy {

    private final Map<String, String> sqlCache = new HashMap<>();

    @Override
    public String getName() {
        return "bollinger";
    }

    @Override
    public boolean isOscelytorRequired() {
        return true;
    }

    @Override
    public String getOscelytorSQL(Map<String, Object> params) {
        final int period = getIntParam(params, "bb_period", 20);
        final double k = getDoubleParam(params, "bb_k", 2.0);

        // БЕРЁМ ИЗ PARAMS, БЕЗ ДЕФОЛТОВ!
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

        // Добавляем отступ для прогрева
        String startDate = fromDate;
        try {
            java.time.LocalDate start = java.time.LocalDate.parse(fromDate);
            start = start.minusDays(period + 1);
            startDate = start.toString();
        } catch (Exception ignored) {}
        final String finalStartDate = startDate;
        final String finalToDate = toDate;

        final String key = "bollinger_" + period + "_" + k + "_" + instrumentsStr.hashCode();
        return sqlCache.computeIfAbsent(key, k2 ->
                String.format("""
                SELECT 
                    symbol, 
                    date,
                    avg(close) OVER (PARTITION BY symbol ORDER BY date ROWS BETWEEN %d PRECEDING AND CURRENT ROW) as middle,
                    stddevPop(close) OVER (PARTITION BY symbol ORDER BY date ROWS BETWEEN %d PRECEDING AND CURRENT ROW) as std,
                    avg(close) OVER (PARTITION BY symbol ORDER BY date ROWS BETWEEN %d PRECEDING AND CURRENT ROW) + %f * stddevPop(close) OVER (PARTITION BY symbol ORDER BY date ROWS BETWEEN %d PRECEDING AND CURRENT ROW) as upper,
                    avg(close) OVER (PARTITION BY symbol ORDER BY date ROWS BETWEEN %d PRECEDING AND CURRENT ROW) - %f * stddevPop(close) OVER (PARTITION BY symbol ORDER BY date ROWS BETWEEN %d PRECEDING AND CURRENT ROW) as lower
                FROM daily_candles
                WHERE symbol IN ('%s')
                  AND date >= '%s' AND date <= '%s'
                ORDER BY symbol, date
                """,
                        period - 1, period - 1, period - 1, k, period - 1,
                        period - 1, k, period - 1,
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

        final int period = getIntParam(params, "bb_period", 20);
        final String fromDate = (String) params.get("fromDate");
        final String toDate = (String) params.get("toDate");

        if (fromDate == null || toDate == null) {
            System.err.println("⚠️ Bollinger: fromDate or toDate is null");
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

                // ФИЛЬТР ПО ДАТЕ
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

        System.out.println("   📊 Bollinger LC: рассчитано для " + result.size() + " символов");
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