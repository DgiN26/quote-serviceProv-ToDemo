package com.example.Univers.strategy.ma_cross;

import com.example.Univers.strategy.SignalStrategy;
import org.springframework.stereotype.Component;
import java.util.List;
import java.util.Locale;
import java.util.Map;

@Component
public class MaCrossSignalStrategy implements SignalStrategy {

    private static final String QUERY_TEMPLATE = """
        WITH ma_fast_calc AS (
            SELECT 
                symbol, date,
                avg(close) OVER (PARTITION BY symbol ORDER BY date ROWS BETWEEN %d PRECEDING AND CURRENT ROW) as ma_fast,
                COUNT(*) OVER (PARTITION BY symbol ORDER BY date ROWS BETWEEN %d PRECEDING AND CURRENT ROW) as fast_count
            FROM daily_candles
            WHERE symbol IN ('%s')
              AND date >= '%s' AND date <= '%s'
        ),
        ma_slow_calc AS (
            SELECT 
                symbol, date,
                avg(close) OVER (PARTITION BY symbol ORDER BY date ROWS BETWEEN %d PRECEDING AND CURRENT ROW) as ma_slow,
                COUNT(*) OVER (PARTITION BY symbol ORDER BY date ROWS BETWEEN %d PRECEDING AND CURRENT ROW) as slow_count
            FROM daily_candles
            WHERE symbol IN ('%s')
              AND date >= '%s' AND date <= '%s'
        ),
        combined AS (
            SELECT 
                f.symbol, f.date, f.ma_fast, s.ma_slow, f.fast_count, s.slow_count,
                lagInFrame(f.ma_fast, 1, 0) OVER (PARTITION BY f.symbol ORDER BY f.date) as prev_ma_fast,
                lagInFrame(s.ma_slow, 1, 0) OVER (PARTITION BY s.symbol ORDER BY s.date) as prev_ma_slow
            FROM ma_fast_calc f
            JOIN ma_slow_calc s ON f.symbol = s.symbol AND f.date = s.date
        )
        SELECT 
            symbol, date,
            CASE 
                WHEN ma_fast > ma_slow AND prev_ma_fast <= prev_ma_slow THEN 'BUY'
                WHEN ma_fast < ma_slow AND prev_ma_fast >= prev_ma_slow THEN 'SELL'
                ELSE 'NONE'
            END as signal,
            ABS(ma_fast - ma_slow) / NULLIF(ma_slow, 0) as strength,
            ma_fast, ma_slow
        FROM combined
        WHERE fast_count >= %d AND slow_count >= %d
          AND signal != 'NONE'
        ORDER BY symbol, date
        """;

    @Override
    public String getName() {
        return "ma_cross";
    }

    @Override
    public String buildQuery(List<String> instruments, String fromDate, String toDate, Map<String, Object> params) {
        int fastPeriod = (int) params.getOrDefault("fast_period", 10);
        int slowPeriod = (int) params.getOrDefault("slow_period", 40);
        String instrumentsStr = String.join("','", instruments);

        return String.format(Locale.US, QUERY_TEMPLATE,
                fastPeriod - 1, fastPeriod - 1,   // для ma_fast
                instrumentsStr, fromDate, toDate,  // для ma_fast_calc
                slowPeriod - 1, slowPeriod - 1,    // для ma_slow
                instrumentsStr, fromDate, toDate,  // для ma_slow_calc
                fastPeriod, slowPeriod);           // для WHERE
    }

    @Override
    public Map<String, Object> parseParams(Map<String, Object> oscParams, Map<String, Object> trendParams, Map<String, Object> lcParams) {
        int fastPeriod = getIntParam(oscParams, "fast_period", 10);
        int slowPeriod = getIntParam(oscParams, "slow_period", 40);

        System.out.println("🔍 MA Cross params: fast_period=" + fastPeriod + ", slow_period=" + slowPeriod);

        return Map.of(
                "fast_period", fastPeriod,
                "slow_period", slowPeriod
        );
    }

    @Override
    public int getMinDataDays() {
        return 40;
    }

    private int getIntParam(Map<String, Object> params, String key, int defaultValue) {
        if (params == null || !params.containsKey(key)) return defaultValue;
        Object value = params.get(key);
        if (value instanceof Number) return ((Number) value).intValue();
        try { return Integer.parseInt(value.toString()); } catch (NumberFormatException e) { return defaultValue; }
    }
}