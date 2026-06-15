package com.example.Univers.strategy.adx;

import com.example.Univers.strategy.SignalStrategy;
import org.springframework.stereotype.Component;
import java.util.List;
import java.util.Locale;
import java.util.Map;

@Component
public class AdxSignalStrategy implements SignalStrategy {

    private static final String QUERY_TEMPLATE = """
        WITH dm_calc AS (
            SELECT 
                symbol, date, high, low, close,
                plus_dm, minus_dm, tr
            FROM (
                SELECT 
                    symbol, date, high, low, close,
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
                    greatest(high - low, abs(high - prev_close), abs(low - prev_close)) as tr,
                    prev_high, prev_low, prev_close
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
            WHERE plus_di IS NOT NULL AND minus_di IS NOT NULL
        ),
        adx_calc AS (
            SELECT 
                symbol, date, plus_di, minus_di, dx,
                avg(dx) OVER (PARTITION BY symbol ORDER BY date ROWS BETWEEN %d PRECEDING AND CURRENT ROW) as adx
            FROM dx_calc
        )
        SELECT 
            symbol, date,
            CASE 
                WHEN adx > %f AND plus_di > minus_di THEN 'BUY'
                WHEN adx > %f AND minus_di > plus_di THEN 'SELL'
                ELSE 'NONE'
            END as signal,
            adx / 100.0 as strength,
            plus_di, minus_di, adx,
            CASE 
                WHEN plus_di > minus_di THEN 'BULLISH'
                WHEN minus_di > plus_di THEN 'BEARISH'
                ELSE 'NEUTRAL'
            END as direction
        FROM adx_calc
        WHERE adx > %f
        ORDER BY symbol, date
        """;

    @Override
    public String getName() {
        return "adx";
    }

    @Override
    public String buildQuery(List<String> instruments, String fromDate, String toDate, Map<String, Object> params) {
        int period = (int) params.getOrDefault("adx_period", 14);
        double trendStrong = (double) params.getOrDefault("trend_strong", 25.0);
        String instrumentsStr = String.join("','", instruments);

        return String.format(Locale.US, QUERY_TEMPLATE,
                instrumentsStr, fromDate, toDate,               // 1-3
                period - 1, period - 1, period - 1,            // 4-6: для smoothed
                period - 1,                                    // 7: для adx_calc
                trendStrong, trendStrong, trendStrong);        // 8-10: для CASE и WHERE
    }

    @Override
    public Map<String, Object> parseParams(Map<String, Object> oscParams, Map<String, Object> trendParams, Map<String, Object> lcParams) {
        int period = getIntParam(oscParams, "adx_period", 14);
        double trendStrong = getDoubleParam(oscParams, "trend_strong", 25.0);

        System.out.println("🔍 ADX params: period=" + period + ", trend_strong=" + trendStrong);

        return Map.of(
                "adx_period", period,
                "trend_strong", trendStrong
        );
    }

    @Override
    public int getMinDataDays() {
        return 28;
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