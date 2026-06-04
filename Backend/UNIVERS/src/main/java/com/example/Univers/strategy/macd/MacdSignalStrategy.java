package com.example.Univers.strategy.macd;

import com.example.Univers.strategy.SignalStrategy;
import org.springframework.stereotype.Component;
import java.util.List;
import java.util.Locale;
import java.util.Map;

@Component
public class MacdSignalStrategy implements SignalStrategy {

    private static final String QUERY_TEMPLATE = """
        WITH ema_calc AS (
            SELECT 
                symbol, date,
                avg(close) OVER (PARTITION BY symbol ORDER BY date ROWS BETWEEN %d PRECEDING AND CURRENT ROW) as ema_fast,
                avg(close) OVER (PARTITION BY symbol ORDER BY date ROWS BETWEEN %d PRECEDING AND CURRENT ROW) as ema_slow,
                COUNT(*) OVER (PARTITION BY symbol ORDER BY date ROWS BETWEEN %d PRECEDING AND CURRENT ROW) as fast_count,
                COUNT(*) OVER (PARTITION BY symbol ORDER BY date ROWS BETWEEN %d PRECEDING AND CURRENT ROW) as slow_count
            FROM daily_candles
            WHERE symbol IN ('%s')
              AND date >= '%s' AND date <= '%s'
        ),
        macd_calc AS (
            SELECT 
                symbol, date,
                ema_fast - ema_slow as macd_line,
                avg(ema_fast - ema_slow) OVER (PARTITION BY symbol ORDER BY date ROWS BETWEEN %d PRECEDING AND CURRENT ROW) as signal_line
            FROM ema_calc
            WHERE fast_count >= %d AND slow_count >= %d
        ),
        cross_calc AS (
            SELECT 
                symbol, date, macd_line, signal_line,
                lagInFrame(macd_line, 1, 0) OVER (PARTITION BY symbol ORDER BY date) as prev_macd,
                lagInFrame(signal_line, 1, 0) OVER (PARTITION BY symbol ORDER BY date) as prev_signal
            FROM macd_calc
        )
        SELECT 
            symbol, date,
            CASE 
                WHEN macd_line > signal_line AND prev_macd <= prev_signal THEN 'BUY'
                WHEN macd_line < signal_line AND prev_macd >= prev_signal THEN 'SELL'
                ELSE 'NONE'
            END as signal,
            ABS(macd_line - signal_line) / NULLIF(ABS(signal_line), 0) as strength,
            macd_line, signal_line, (macd_line - signal_line) as histogram
        FROM cross_calc
        WHERE signal != 'NONE'
        ORDER BY symbol, date
        """;

    @Override
    public String getName() {
        return "macd";
    }

    @Override
    public String buildQuery(List<String> instruments, String fromDate, String toDate, Map<String, Object> params) {
        int fastPeriod = (int) params.getOrDefault("fast_period", 12);
        int slowPeriod = (int) params.getOrDefault("slow_period", 26);
        int signalPeriod = (int) params.getOrDefault("signal_period", 9);
        String instrumentsStr = String.join("','", instruments);

        return String.format(Locale.US, QUERY_TEMPLATE,
                fastPeriod - 1, slowPeriod - 1, fastPeriod - 1, slowPeriod - 1,
                instrumentsStr, fromDate, toDate,
                signalPeriod - 1, fastPeriod, slowPeriod);
    }

    @Override
    public Map<String, Object> parseParams(Map<String, Object> oscParams, Map<String, Object> trendParams, Map<String, Object> lcParams) {
        int fastPeriod = getIntParam(oscParams, "fast_period", 12);
        int slowPeriod = getIntParam(oscParams, "slow_period", 26);
        int signalPeriod = getIntParam(oscParams, "signal_period", 9);

        System.out.println("🔍 MACD params: fast=" + fastPeriod + ", slow=" + slowPeriod + ", signal=" + signalPeriod);

        return Map.of(
                "fast_period", fastPeriod,
                "slow_period", slowPeriod,
                "signal_period", signalPeriod
        );
    }

    @Override
    public int getMinDataDays() {
        return 26;
    }

    private int getIntParam(Map<String, Object> params, String key, int defaultValue) {
        if (params == null || !params.containsKey(key)) return defaultValue;
        Object value = params.get(key);
        if (value instanceof Number) return ((Number) value).intValue();
        try { return Integer.parseInt(value.toString()); } catch (NumberFormatException e) { return defaultValue; }
    }
}