package com.example.Univers.strategy.adx;

import com.example.Univers.service.DataLoadService;
import com.example.Univers.strategy.Strategy;
import org.springframework.stereotype.Component;

import java.util.*;

@Component
public class ADXStrategy implements Strategy {

    private final Map<String, String> sqlCache = new HashMap<>();

    @Override
    public String getName() {
        return "adx";
    }

    @Override
    public boolean isOscelytorRequired() {
        return true;
    }

    @Override
    public String getOscelytorSQL(Map<String, Object> params) {
        final int period = getIntParam(params, "adx_period", 14);
        final double trendStrong = getDoubleParam(params, "trend_strong", 25.0);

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

        final String trendStrongStr = String.valueOf(trendStrong).replace(',', '.');
        final String finalFromDate = fromDate;
        final String finalToDate = toDate;

        // Добавляем отступ для прогрева
        String startDate = fromDate;
        try {
            java.time.LocalDate start = java.time.LocalDate.parse(fromDate);
            start = start.minusDays(period + 1);
            startDate = start.toString();
        } catch (Exception ignored) {}
        final String finalStartDate = startDate;

        final String key = "adx_" + period + "_" + trendStrongStr + "_" + instrumentsStr.hashCode();
        return sqlCache.computeIfAbsent(key, k ->
                String.format("""
                WITH dm_calc AS (
                    SELECT 
                        symbol, date,
                        CASE 
                            WHEN (high - prev_high) > (prev_low - low) AND (high - prev_high) > 0 
                            THEN high - prev_high
                            ELSE 0 
                        END as plus_dm,
                        CASE 
                            WHEN (prev_low - low) > (high - prev_high) AND (prev_low - low) > 0 
                            THEN prev_low - low
                            ELSE 0 
                        END as minus_dm,
                        greatest(high - low, abs(high - prev_close), abs(low - prev_close)) as tr
                    FROM (
                        SELECT 
                            symbol, date, high, low, close,
                            lagInFrame(high, 1, high) OVER (PARTITION BY symbol ORDER BY date) as prev_high,
                            lagInFrame(low, 1, low) OVER (PARTITION BY symbol ORDER BY date) as prev_low,
                            lagInFrame(close, 1, close) OVER (PARTITION BY symbol ORDER BY date) as prev_close
                        FROM daily_candles
                        WHERE symbol IN ('%s')
                          AND date >= '%s' AND date <= '%s'
                    )
                ),
                smoothed AS (
                    SELECT 
                        symbol, date,
                        avg(plus_dm) OVER (PARTITION BY symbol ORDER BY date ROWS BETWEEN %d PRECEDING AND CURRENT ROW) as smooth_plus,
                        avg(minus_dm) OVER (PARTITION BY symbol ORDER BY date ROWS BETWEEN %d PRECEDING AND CURRENT ROW) as smooth_minus,
                        avg(tr) OVER (PARTITION BY symbol ORDER BY date ROWS BETWEEN %d PRECEDING AND CURRENT ROW) as smooth_tr
                    FROM dm_calc
                ),
                di_calc AS (
                    SELECT 
                        symbol, date,
                        100 * smooth_plus / NULLIF(smooth_tr, 0) as plus_di,
                        100 * smooth_minus / NULLIF(smooth_tr, 0) as minus_di
                    FROM smoothed
                ),
                dx_calc AS (
                    SELECT 
                        symbol, date, plus_di, minus_di,
                        100 * abs(plus_di - minus_di) / (plus_di + minus_di + 0.001) as dx
                    FROM di_calc
                ),
                adx_calc AS (
                    SELECT 
                        symbol, date, plus_di, minus_di, dx,
                        avg(dx) OVER (PARTITION BY symbol ORDER BY date ROWS BETWEEN %d PRECEDING AND CURRENT ROW) as adx
                    FROM dx_calc
                )
                SELECT 
                    symbol, date,
                    plus_di, minus_di, adx,
                    CASE 
                        WHEN plus_di > minus_di AND adx > %s THEN 'BULLISH'
                        WHEN minus_di > plus_di AND adx > %s THEN 'BEARISH'
                        ELSE 'NEUTRAL'
                    END as direction,
                    CASE 
                        WHEN plus_di > minus_di AND adx > %s THEN 'BUY'
                        WHEN minus_di > plus_di AND adx > %s THEN 'SELL'
                        ELSE 'NONE'
                    END as signal
                FROM adx_calc
                WHERE adx > 0
                ORDER BY symbol, date
                """,
                        instrumentsStr, finalStartDate, finalToDate,
                        period - 1, period - 1, period - 1,
                        period - 1,
                        trendStrongStr, trendStrongStr, trendStrongStr, trendStrongStr)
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
            System.err.println("⚠️ ADX: fromDate or toDate is null");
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

                String signal = (String) osc.get("signal");
                String direction = (String) osc.get("direction");

                Map<String, Object> lc = new LinkedHashMap<>(osc);
                lc.put("signal", signal != null ? signal : "NONE");
                lc.put("direction", direction != null ? direction : "NEUTRAL");
                lc.put("strength", "NONE".equals(signal) ? 0.0 : 1.0);

                symbolLC.put(date, lc);
            }

            if (!symbolLC.isEmpty()) {
                result.put(symbol, symbolLC);
            }
        }

        System.out.println("   📊 ADX LC: рассчитано для " + result.size() + " символов");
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