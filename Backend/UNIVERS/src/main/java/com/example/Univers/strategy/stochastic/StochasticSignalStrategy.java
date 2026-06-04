package com.example.Univers.strategy.stochastic;

import com.example.Univers.strategy.SignalStrategy;
import org.springframework.stereotype.Component;
import java.util.List;
import java.util.Locale;
import java.util.Map;

@Component
public class StochasticSignalStrategy implements SignalStrategy {

    private static final String QUERY_TEMPLATE = """
        WITH stoch_k_calc AS (
            SELECT 
                symbol, date,
                (close - min_low) / (max_high - min_low) * 100 as k,
                COUNT(*) OVER (PARTITION BY symbol ORDER BY date ROWS BETWEEN %d PRECEDING AND CURRENT ROW) as k_count
            FROM (
                SELECT 
                    symbol, date, close,
                    min(low) OVER (PARTITION BY symbol ORDER BY date ROWS BETWEEN %d PRECEDING AND CURRENT ROW) as min_low,
                    max(high) OVER (PARTITION BY symbol ORDER BY date ROWS BETWEEN %d PRECEDING AND CURRENT ROW) as max_high
                FROM daily_candles
                WHERE symbol IN ('%s')
                  AND date >= '%s' AND date <= '%s'
            )
            WHERE max_high != min_low
        ),
        stoch_d_calc AS (
            SELECT 
                symbol, date, k,
                avg(k) OVER (PARTITION BY symbol ORDER BY date ROWS BETWEEN %d PRECEDING AND CURRENT ROW) as d
            FROM stoch_k_calc
            WHERE k_count >= %d
        ),
        stoch_prev AS (
            SELECT 
                symbol, date, k, d,
                lagInFrame(k, 1, 0) OVER (PARTITION BY symbol ORDER BY date) as prev_k,
                lagInFrame(d, 1, 0) OVER (PARTITION BY symbol ORDER BY date) as prev_d
            FROM stoch_d_calc
        )
        SELECT 
            symbol, date,
            CASE 
                WHEN k > d AND k < %f AND prev_k <= prev_d THEN 'BUY'
                WHEN k < d AND k > %f AND prev_k >= prev_d THEN 'SELL'
                ELSE 'NONE'
            END as signal,
            ABS(k - d) / 100.0 as strength,
            k as slow_k, d as slow_d
        FROM stoch_prev
        WHERE signal != 'NONE'
        ORDER BY symbol, date
        """;

    @Override
    public String getName() {
        return "stochastic";
    }

    @Override
    public String buildQuery(List<String> instruments, String fromDate, String toDate, Map<String, Object> params) {
        int kPeriod = (int) params.getOrDefault("k_period", 14);
        int dPeriod = (int) params.getOrDefault("d_period", 3);
        double oversold = (double) params.getOrDefault("oversold", 20.0);
        double overbought = (double) params.getOrDefault("overbought", 80.0);
        String instrumentsStr = String.join("','", instruments);

        return String.format(Locale.US, QUERY_TEMPLATE,
                kPeriod - 1,    // 1: для k_count
                kPeriod - 1,    // 2: для min_low
                kPeriod - 1,    // 3: для max_high
                instrumentsStr, // 4
                fromDate,       // 5
                toDate,         // 6
                dPeriod - 1,    // 7: для avg(k) OVER ROWS
                kPeriod,        // 8: для k_count >= %d
                oversold,       // 9
                overbought);    // 10
    }

    @Override
    public Map<String, Object> parseParams(Map<String, Object> oscParams, Map<String, Object> trendParams, Map<String, Object> lcParams) {
        int kPeriod = getIntParam(oscParams, "k_period", 14);
        int dPeriod = getIntParam(oscParams, "d_period", 3);
        double oversold = getDoubleParam(oscParams, "oversold", 20.0);
        double overbought = getDoubleParam(oscParams, "overbought", 80.0);

        System.out.println("🔍 Stochastic params: k_period=" + kPeriod + ", d_period=" + dPeriod +
                ", oversold=" + oversold + ", overbought=" + overbought);

        return Map.of(
                "k_period", kPeriod,
                "d_period", dPeriod,
                "oversold", oversold,
                "overbought", overbought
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