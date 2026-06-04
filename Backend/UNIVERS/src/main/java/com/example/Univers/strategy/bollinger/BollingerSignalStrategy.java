package com.example.Univers.strategy.bollinger;

import com.example.Univers.strategy.SignalStrategy;
import org.springframework.stereotype.Component;
import java.util.List;
import java.util.Locale;
import java.util.Map;

@Component
public class BollingerSignalStrategy implements SignalStrategy {

    private static final String QUERY_TEMPLATE = """
        SELECT 
            symbol, date,
            CASE 
                WHEN close < (middle - %f * std) THEN 'BUY'
                WHEN close > (middle + %f * std) THEN 'SELL'
                ELSE 'NONE'
            END as signal,
            1.0 as strength
        FROM (
            SELECT 
                symbol, date, close,
                avg(close) OVER (PARTITION BY symbol ORDER BY date ROWS BETWEEN %d PRECEDING AND CURRENT ROW) as middle,
                stddevPop(close) OVER (PARTITION BY symbol ORDER BY date ROWS BETWEEN %d PRECEDING AND CURRENT ROW) as std,
                COUNT(*) OVER (PARTITION BY symbol ORDER BY date ROWS BETWEEN %d PRECEDING AND CURRENT ROW) as days_count
            FROM daily_candles
            WHERE symbol IN ('%s')
              AND date >= '%s' AND date <= '%s'
        )
        WHERE days_count >= %d
          AND (close < (middle - %f * std) OR close > (middle + %f * std))
        ORDER BY symbol, date
        """;

    @Override
    public String getName() {
        return "bollinger";
    }

    @Override
    public String buildQuery(List<String> instruments, String fromDate, String toDate, Map<String, Object> params) {
        int period = (int) params.getOrDefault("bb_period", 20);
        double k = (double) params.getOrDefault("bb_k", 2.0);
        String instrumentsStr = String.join("','", instruments);

        return String.format(Locale.US, QUERY_TEMPLATE,
                k, k,                    // 1-2: для CASE
                period - 1,              // 3: для middle
                period - 1,              // 4: для std
                period - 1,              // 5: для days_count
                instrumentsStr, fromDate, toDate,  // 6-8
                period,                  // 9: для days_count >= %d
                k, k);                   // 10-11: для WHERE
    }

    @Override
    public Map<String, Object> parseParams(Map<String, Object> oscParams, Map<String, Object> trendParams, Map<String, Object> lcParams) {
        int period = getIntParam(oscParams, "bb_period", 20);
        double k = getDoubleParam(oscParams, "bb_k", 2.0);

        System.out.println("🔍 Bollinger params: period=" + period + ", k=" + k);

        return Map.of(
                "bb_period", period,
                "bb_k", k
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