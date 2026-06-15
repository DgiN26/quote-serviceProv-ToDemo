package com.example.Univers.strategy.keltner;

import com.example.Univers.strategy.SignalStrategy;
import org.springframework.stereotype.Component;
import java.util.List;
import java.util.Locale;
import java.util.Map;

@Component
public class KeltnerSignalStrategy implements SignalStrategy {

    private static final String QUERY_TEMPLATE = """
        WITH keltner_calc AS (
            SELECT 
                symbol, date, close,
                avg(close) OVER (PARTITION BY symbol ORDER BY date ROWS BETWEEN %d PRECEDING AND CURRENT ROW) as middle,
                avg(tr) OVER (PARTITION BY symbol ORDER BY date ROWS BETWEEN %d PRECEDING AND CURRENT ROW) as atr,
                COUNT(*) OVER (PARTITION BY symbol ORDER BY date ROWS BETWEEN %d PRECEDING AND CURRENT ROW) as days_count
            FROM (
                SELECT 
                    symbol, date, close,
                    greatest(high - low, abs(high - lagInFrame(close, 1, close) OVER (PARTITION BY symbol ORDER BY date)), abs(low - lagInFrame(close, 1, close) OVER (PARTITION BY symbol ORDER BY date))) as tr
                FROM daily_candles
                WHERE symbol IN ('%s')
                  AND date >= '%s' AND date <= '%s'
            )
        )
        SELECT 
            symbol, date,
            CASE 
                WHEN close < (middle - %f * atr) THEN 'BUY'
                WHEN close > (middle + %f * atr) THEN 'SELL'
                ELSE 'NONE'
            END as signal,
            1.0 as strength,
            (middle - %f * atr) as lower_band,
            middle as middle_band,
            (middle + %f * atr) as upper_band,
            atr
        FROM keltner_calc
        WHERE days_count >= %d
          AND (close < (middle - %f * atr) OR close > (middle + %f * atr))
        ORDER BY symbol, date
        """;

    @Override
    public String getName() {
        return "keltner";
    }

    @Override
    public String buildQuery(List<String> instruments, String fromDate, String toDate, Map<String, Object> params) {
        int period = (int) params.getOrDefault("kc_period", 20);
        double multiplier = (double) params.getOrDefault("kc_multiplier", 1.5);
        int atrPeriod = (int) params.getOrDefault("atr_period", 20);
        String instrumentsStr = String.join("','", instruments);

        return String.format(Locale.US, QUERY_TEMPLATE,
                period - 1,           // 1: для middle
                atrPeriod - 1,        // 2: для atr
                period - 1,           // 3: для days_count
                instrumentsStr,       // 4
                fromDate,             // 5
                toDate,               // 6
                multiplier,           // 7: для lower
                multiplier,           // 8: для upper
                multiplier,           // 9: для lower_band
                multiplier,           // 10: для upper_band
                period,               // 11: для days_count >=
                multiplier,           // 12: для WHERE
                multiplier);          // 13: для WHERE
    }

    @Override
    public Map<String, Object> parseParams(Map<String, Object> oscParams, Map<String, Object> trendParams, Map<String, Object> lcParams) {
        int period = getIntParam(oscParams, "kc_period", 20);
        double multiplier = getDoubleParam(oscParams, "kc_multiplier", 1.5);
        int atrPeriod = getIntParam(oscParams, "atr_period", 20);

        System.out.println("🔍 Keltner params: period=" + period + ", multiplier=" + multiplier + ", atr_period=" + atrPeriod);

        return Map.of(
                "kc_period", period,
                "kc_multiplier", multiplier,
                "atr_period", atrPeriod
        );
    }

    @Override
    public int getMinDataDays() {
        return 20;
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