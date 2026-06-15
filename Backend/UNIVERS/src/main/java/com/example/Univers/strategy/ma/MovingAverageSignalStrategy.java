package com.example.Univers.strategy.ma;

import com.example.Univers.strategy.SignalStrategy;
import org.springframework.stereotype.Component;
import java.util.List;
import java.util.Locale;
import java.util.Map;

@Component
public class MovingAverageSignalStrategy implements SignalStrategy {

    private static final String QUERY_TEMPLATE = """
        WITH ma_base AS (
            SELECT 
                symbol, date, close,
                avg(close) OVER (PARTITION BY symbol ORDER BY date ROWS BETWEEN %d PRECEDING AND CURRENT ROW) as ma,
                lagInFrame(close, 1, close) OVER (PARTITION BY symbol ORDER BY date) as prev_close
            FROM daily_candles
            WHERE symbol IN ('%s')
              AND date >= '%s' AND date <= '%s'
        ),
        ma_with_prev AS (
            SELECT 
                symbol, date, close, ma, prev_close,
                lagInFrame(ma, 1, 0) OVER (PARTITION BY symbol ORDER BY date) as prev_ma
            FROM ma_base
        )
        SELECT 
            symbol, date,
            CASE 
                WHEN close > ma AND prev_close <= prev_ma THEN 'BUY'
                WHEN close < ma AND prev_close >= prev_ma THEN 'SELL'
                ELSE 'NONE'
            END as signal,
            ABS(close - ma) / NULLIF(ma, 0.001) as strength,
            ma
        FROM ma_with_prev
        WHERE ma IS NOT NULL
        ORDER BY symbol, date
        """;

    @Override
    public String getName() {
        return "ma";
    }

    @Override
    public String buildQuery(List<String> instruments, String fromDate, String toDate, Map<String, Object> params) {
        int period = (int) params.getOrDefault("period", 20);
        String instrumentsStr = String.join("','", instruments);

        return String.format(Locale.US, QUERY_TEMPLATE,
                period - 1,
                instrumentsStr, fromDate, toDate);
    }

    @Override
    public Map<String, Object> parseParams(Map<String, Object> oscParams, Map<String, Object> trendParams, Map<String, Object> lcParams) {
        int period = getIntParam(oscParams, "period", 20);

        System.out.println("🔍 Moving Average params: period=" + period);

        return Map.of(
                "period", period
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
}