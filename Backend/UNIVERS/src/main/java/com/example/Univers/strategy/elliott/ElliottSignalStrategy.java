package com.example.Univers.strategy.elliott;

import com.example.Univers.strategy.SignalStrategy;
import org.springframework.stereotype.Component;
import java.util.List;
import java.util.Locale;
import java.util.Map;

@Component
public class ElliottSignalStrategy implements SignalStrategy {

    private static final String QUERY_TEMPLATE = """
        WITH price_changes AS (
            SELECT 
                symbol, date, close,
                (close - lagInFrame(close, 1, close) OVER (PARTITION BY symbol ORDER BY date)) / 
                NULLIF(lagInFrame(close, 1, close) OVER (PARTITION BY symbol ORDER BY date), 0) * 100 as change_pct,
                ROW_NUMBER() OVER (PARTITION BY symbol ORDER BY date) as rn
            FROM daily_candles
            WHERE symbol IN ('%s')
              AND date >= '%s' AND date <= '%s'
        ),
        wave_detection AS (
            SELECT 
                symbol, date, close, change_pct, rn,
                CASE 
                    WHEN change_pct > %f AND change_pct > lagInFrame(change_pct, 1, 0) OVER (PARTITION BY symbol ORDER BY date) 
                        THEN 'IMPULSE_UP'
                    WHEN change_pct < -%f AND change_pct < lagInFrame(change_pct, 1, 0) OVER (PARTITION BY symbol ORDER BY date) 
                        THEN 'IMPULSE_DOWN'
                    ELSE 'CORRECTIVE'
                END as wave_type,
                ABS(change_pct) as wave_strength
            FROM price_changes
        ),
        wave_count AS (
            SELECT 
                symbol, date, wave_type, wave_strength, rn,
                SUM(CASE WHEN wave_type IN ('IMPULSE_UP', 'IMPULSE_DOWN') THEN 1 ELSE 0 END) 
                    OVER (PARTITION BY symbol ORDER BY date ROWS BETWEEN 4 PRECEDING AND CURRENT ROW) as impulse_count
            FROM wave_detection
        )
        SELECT 
            symbol, date,
            CASE 
                WHEN wave_type = 'IMPULSE_UP' AND impulse_count >= 3 THEN 'BUY'
                WHEN wave_type = 'IMPULSE_DOWN' AND impulse_count >= 3 THEN 'SELL'
                ELSE 'NONE'
            END as signal,
            wave_strength / 100.0 as strength,
            wave_type,
            CASE 
                WHEN wave_type = 'IMPULSE_UP' THEN 'BULLISH'
                WHEN wave_type = 'IMPULSE_DOWN' THEN 'BEARISH'
                ELSE 'NEUTRAL'
            END as wave_phase
        FROM wave_count
        WHERE impulse_count >= 3
        ORDER BY symbol, date
        """;

    @Override
    public String getName() {
        return "elliott";
    }

    @Override
    public String buildQuery(List<String> instruments, String fromDate, String toDate, Map<String, Object> params) {
        double minWaveAmplitude = (double) params.getOrDefault("min_wave_amplitude", 2.0);
        String instrumentsStr = String.join("','", instruments);

        return String.format(Locale.US, QUERY_TEMPLATE,
                instrumentsStr, fromDate, toDate,
                minWaveAmplitude, minWaveAmplitude);
    }

    @Override
    public Map<String, Object> parseParams(Map<String, Object> oscParams, Map<String, Object> trendParams, Map<String, Object> lcParams) {
        double minWaveAmplitude = getDoubleParam(oscParams, "min_wave_amplitude", 2.0);

        System.out.println("🔍 Elliott params: min_wave_amplitude=" + minWaveAmplitude);

        return Map.of(
                "min_wave_amplitude", minWaveAmplitude
        );
    }

    @Override
    public int getMinDataDays() {
        return 5;
    }

    private double getDoubleParam(Map<String, Object> params, String key, double defaultValue) {
        if (params == null || !params.containsKey(key)) return defaultValue;
        Object value = params.get(key);
        if (value instanceof Number) return ((Number) value).doubleValue();
        try { return Double.parseDouble(value.toString()); } catch (NumberFormatException e) { return defaultValue; }
    }
}