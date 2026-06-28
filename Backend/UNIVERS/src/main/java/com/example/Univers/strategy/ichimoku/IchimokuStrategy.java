package com.example.Univers.strategy.ichimoku;

import com.example.Univers.service.DataLoadService;
import com.example.Univers.strategy.Strategy;
import org.springframework.stereotype.Component;

import java.util.*;

@Component
public class IchimokuStrategy implements Strategy {

    private final Map<String, String> sqlCache = new HashMap<>();

    @Override
    public String getName() {
        return "ichimoku";
    }

    @Override
    public boolean isOscelytorRequired() {
        return true;
    }

    @Override
    public String getOscelytorSQL(Map<String, Object> params) {
        final int tenkanPeriod = getIntParam(params, "tenkan_period", 9);
        final int kijunPeriod = getIntParam(params, "kijun_period", 26);
        final int senkouPeriod = getIntParam(params, "senkou_b_period", 52);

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
            start = start.minusDays(senkouPeriod + 1);
            startDate = start.toString();
        } catch (Exception ignored) {}
        final String finalStartDate = startDate;
        final String finalToDate = toDate;

        final String key = "ichimoku_" + tenkanPeriod + "_" + kijunPeriod + "_" + senkouPeriod + "_" + instrumentsStr.hashCode();
        return sqlCache.computeIfAbsent(key, k ->
                String.format("""
                WITH price_data AS (
                    SELECT 
                        symbol, date, close,
                        max(high) OVER (PARTITION BY symbol ORDER BY date ROWS BETWEEN %d PRECEDING AND CURRENT ROW) as high_tenkan,
                        min(low) OVER (PARTITION BY symbol ORDER BY date ROWS BETWEEN %d PRECEDING AND CURRENT ROW) as low_tenkan,
                        max(high) OVER (PARTITION BY symbol ORDER BY date ROWS BETWEEN %d PRECEDING AND CURRENT ROW) as high_kijun,
                        min(low) OVER (PARTITION BY symbol ORDER BY date ROWS BETWEEN %d PRECEDING AND CURRENT ROW) as low_kijun,
                        max(high) OVER (PARTITION BY symbol ORDER BY date ROWS BETWEEN %d PRECEDING AND CURRENT ROW) as high_senkou,
                        min(low) OVER (PARTITION BY symbol ORDER BY date ROWS BETWEEN %d PRECEDING AND CURRENT ROW) as low_senkou,
                        lagInFrame(close, 1, close) OVER (PARTITION BY symbol ORDER BY date) as prev_close
                    FROM daily_candles
                    WHERE symbol IN ('%s')
                      AND date >= '%s' AND date <= '%s'
                ),
                ichimoku_calc AS (
                    SELECT 
                        symbol, date, close, prev_close,
                        (high_tenkan + low_tenkan) / 2 as tenkan,
                        (high_kijun + low_kijun) / 2 as kijun,
                        (high_senkou + low_senkou) / 2 as senkou_b
                    FROM price_data
                )
                SELECT 
                    symbol, date,
                    tenkan, kijun, senkou_b,
                    CASE 
                        WHEN close > tenkan AND close > kijun AND close > senkou_b THEN 'ABOVE'
                        WHEN close < tenkan AND close < kijun AND close < senkou_b THEN 'BELOW'
                        ELSE 'INSIDE'
                    END as cloud_position,
                    CASE 
                        WHEN prev_close <= tenkan AND close > tenkan AND close > kijun AND close > senkou_b THEN 'BUY'
                        WHEN prev_close >= tenkan AND close < tenkan AND close < kijun AND close < senkou_b THEN 'SELL'
                        ELSE 'NONE'
                    END as signal
                FROM ichimoku_calc
                WHERE tenkan IS NOT NULL AND kijun IS NOT NULL AND senkou_b IS NOT NULL
                ORDER BY symbol, date
                """,
                        tenkanPeriod - 1, tenkanPeriod - 1,
                        kijunPeriod - 1, kijunPeriod - 1,
                        senkouPeriod - 1, senkouPeriod - 1,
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

        final String fromDate = (String) params.get("fromDate");
        final String toDate = (String) params.get("toDate");

        if (fromDate == null || toDate == null) {
            System.err.println("⚠️ Ichimoku: fromDate or toDate is null");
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
                String cloudPosition = (String) osc.get("cloud_position");

                if (!"NONE".equals(signal)) {
                    if ("ABOVE".equals(cloudPosition) && "BUY".equals(signal)) {
                        signal = "STRONG_BUY";
                    } else if ("BELOW".equals(cloudPosition) && "SELL".equals(signal)) {
                        signal = "STRONG_SELL";
                    }
                }

                Map<String, Object> lc = new LinkedHashMap<>(osc);
                lc.put("signal", signal != null ? signal : "NONE");
                lc.put("cloud_position", cloudPosition != null ? cloudPosition : "INSIDE");
                lc.put("strength", "NONE".equals(signal) ? 0.0 : 1.0);

                symbolLC.put(date, lc);
            }

            if (!symbolLC.isEmpty()) {
                result.put(symbol, symbolLC);
            }
        }

        System.out.println("   📊 Ichimoku LC: рассчитано для " + result.size() + " символов");
        return result;
    }

    private int getIntParam(Map<String, Object> params, String key, int defaultValue) {
        if (params == null || !params.containsKey(key)) return defaultValue;
        Object value = params.get(key);
        if (value instanceof Number) return ((Number) value).intValue();
        try { return Integer.parseInt(value.toString()); } catch (NumberFormatException e) { return defaultValue; }
    }
}