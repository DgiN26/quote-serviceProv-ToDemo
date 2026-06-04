package com.example.Univers.strategy.rsi;

import com.example.Univers.strategy.SignalStrategy;
import org.springframework.stereotype.Component;
import java.util.List;
import java.util.Locale;
import java.util.Map;

@Component
public class RsiSignalStrategy implements SignalStrategy {

    private static final String QUERY_TEMPLATE = """
        WITH rsi_calc AS (
            SELECT 
                symbol, date,
                100 - (100 / (1 + (avg_gain / NULLIF(avg_loss, 0)))) as rsi,
                lagInFrame(100 - (100 / (1 + (avg_gain / NULLIF(avg_loss, 0)))), 1, 50) OVER (PARTITION BY symbol ORDER BY date) as prev_rsi
            FROM (
                SELECT 
                    symbol, date,
                    avgIf(change, change > 0) OVER (PARTITION BY symbol ORDER BY date ROWS BETWEEN %d PRECEDING AND CURRENT ROW) as avg_gain,
                    avgIf(-change, change < 0) OVER (PARTITION BY symbol ORDER BY date ROWS BETWEEN %d PRECEDING AND CURRENT ROW) as avg_loss,
                    COUNT(*) OVER (PARTITION BY symbol ORDER BY date ROWS BETWEEN %d PRECEDING AND CURRENT ROW) as days_count
                FROM (
                    SELECT 
                        symbol, date,
                        close - lagInFrame(close, 1, close) OVER (PARTITION BY symbol ORDER BY date) as change
                    FROM daily_candles
                    WHERE symbol IN ('%s')
                      AND date >= '%s' AND date <= '%s'
                )
            )
            WHERE days_count >= %d
        )
        SELECT 
            symbol, date,
            CASE 
                WHEN prev_rsi <= %f AND rsi > %f THEN 'BUY'
                WHEN prev_rsi >= %f AND rsi < %f THEN 'SELL'
                ELSE 'NONE'
            END as signal,
            1.0 as strength,
            rsi
        FROM rsi_calc
        WHERE (prev_rsi <= %f AND rsi > %f) OR (prev_rsi >= %f AND rsi < %f)
        ORDER BY symbol, date
        """;

    @Override
    public String getName() {
        return "rsi";
    }

    @Override
    public String buildQuery(List<String> instruments, String fromDate, String toDate, Map<String, Object> params) {
        int period = (int) params.getOrDefault("period", 14);
        double oversold = (double) params.getOrDefault("oversold", 30.0);
        double overbought = (double) params.getOrDefault("overbought", 70.0);
        int maPeriod = (int) params.getOrDefault("ma_period", 200);
        String instrumentsStr = String.join("','", instruments);

        System.out.println("🔍 RSI params: period=" + period +
                ", oversold=" + oversold +
                ", overbought=" + overbought +
                ", ma_period=" + maPeriod);

        return String.format(Locale.US, QUERY_TEMPLATE,
                period - 1, period - 1, period - 1,
                instrumentsStr, fromDate, toDate, period,
                oversold, oversold, overbought, overbought,
                oversold, oversold, overbought, overbought);
    }

    @Override
    public Map<String, Object> parseParams(Map<String, Object> oscParams, Map<String, Object> trendParams, Map<String, Object> lcParams) {
        return Map.of(
                "period", getIntParam(oscParams, "rsi_period", 14),
                "oversold", getDoubleParam(oscParams, "oversold", 30.0),
                "overbought", getDoubleParam(oscParams, "overbought", 70.0),
                "ma_period", getIntParam(oscParams, "ma_period", 200)
        );
    }

    @Override
    public int getMinDataDays() {
        return 14;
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