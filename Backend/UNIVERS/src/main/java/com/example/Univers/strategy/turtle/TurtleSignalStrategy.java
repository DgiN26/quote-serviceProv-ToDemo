package com.example.Univers.strategy.turtle;

import com.example.Univers.strategy.SignalStrategy;
import org.springframework.stereotype.Component;
import java.util.List;
import java.util.Locale;
import java.util.Map;

@Component
public class TurtleSignalStrategy implements SignalStrategy {

    private static final String QUERY_TEMPLATE = """
        WITH turtle_system AS (
            SELECT 
                symbol, 
                date, 
                close,
                max(high) OVER (PARTITION BY symbol ORDER BY date ROWS BETWEEN %d PRECEDING AND CURRENT ROW) as high_entry,
                min(low) OVER (PARTITION BY symbol ORDER BY date ROWS BETWEEN %d PRECEDING AND CURRENT ROW) as low_entry,
                max(high) OVER (PARTITION BY symbol ORDER BY date ROWS BETWEEN %d PRECEDING AND CURRENT ROW) as high_exit,
                min(low) OVER (PARTITION BY symbol ORDER BY date ROWS BETWEEN %d PRECEDING AND CURRENT ROW) as low_exit
            FROM daily_candles
            WHERE symbol IN ('%s')
              AND date >= '%s' AND date <= '%s'
        )
        SELECT 
            symbol, 
            date,
            CASE 
                WHEN close > high_entry THEN 'BUY'
                WHEN close < low_entry THEN 'SELL'
                ELSE 'NONE'
            END as signal,
            1.0 as strength,
            high_entry,
            low_entry,
            high_exit,
            low_exit
        FROM turtle_system
        WHERE high_entry IS NOT NULL
          AND (close > high_entry OR close < low_entry)
        ORDER BY symbol, date
        """;

    @Override
    public String getName() {
        return "turtle";
    }

    @Override
    public String buildQuery(List<String> instruments, String fromDate, String toDate, Map<String, Object> params) {
        int entryPeriod = (int) params.getOrDefault("system1_entry", 20);
        int exitPeriod = (int) params.getOrDefault("system1_exit", 10);
        String instrumentsStr = String.join("','", instruments);

        return String.format(Locale.US, QUERY_TEMPLATE,
                entryPeriod - 1,    // для high_entry
                entryPeriod - 1,    // для low_entry
                exitPeriod - 1,     // для high_exit
                exitPeriod - 1,     // для low_exit
                instrumentsStr,
                fromDate,
                toDate);
    }

    @Override
    public Map<String, Object> parseParams(Map<String, Object> oscParams, Map<String, Object> trendParams, Map<String, Object> lcParams) {
        int entryPeriod = getIntParam(oscParams, "system1_entry", 20);
        int exitPeriod = getIntParam(oscParams, "system1_exit", 10);
        int system2Entry = getIntParam(oscParams, "system2_entry", 55);
        int system2Exit = getIntParam(oscParams, "system2_exit", 20);
        boolean useSystem1 = (boolean) oscParams.getOrDefault("use_system1", true);
        boolean useSystem2 = (boolean) oscParams.getOrDefault("use_system2", false);

        System.out.println("🔍 Turtle params: entry=" + entryPeriod + ", exit=" + exitPeriod);

        return Map.of(
                "system1_entry", entryPeriod,
                "system1_exit", exitPeriod,
                "system2_entry", system2Entry,
                "system2_exit", system2Exit,
                "use_system1", useSystem1,
                "use_system2", useSystem2
        );
    }

    @Override
    public int getMinDataDays() {
        return 55;
    }

    private int getIntParam(Map<String, Object> params, String key, int defaultValue) {
        if (params == null || !params.containsKey(key)) return defaultValue;
        Object value = params.get(key);
        if (value instanceof Number) return ((Number) value).intValue();
        try { return Integer.parseInt(value.toString()); } catch (NumberFormatException e) { return defaultValue; }
    }
}