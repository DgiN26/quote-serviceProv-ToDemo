package com.example.Univers.strategy.ichimoku;

import com.example.Univers.strategy.SignalStrategy;
import org.springframework.stereotype.Component;
import java.util.List;
import java.util.Locale;
import java.util.Map;

@Component
public class IchimokuSignalStrategy implements SignalStrategy {

    private static final String QUERY_TEMPLATE = """
        WITH price_data AS (
            SELECT 
                symbol, date, high, low, close,
                max(high) OVER (PARTITION BY symbol ORDER BY date ROWS BETWEEN %d PRECEDING AND CURRENT ROW) as high_tenkan,
                min(low) OVER (PARTITION BY symbol ORDER BY date ROWS BETWEEN %d PRECEDING AND CURRENT ROW) as low_tenkan,
                max(high) OVER (PARTITION BY symbol ORDER BY date ROWS BETWEEN %d PRECEDING AND CURRENT ROW) as high_kijun,
                min(low) OVER (PARTITION BY symbol ORDER BY date ROWS BETWEEN %d PRECEDING AND CURRENT ROW) as low_kijun,
                max(high) OVER (PARTITION BY symbol ORDER BY date ROWS BETWEEN %d PRECEDING AND CURRENT ROW) as high_senkou,
                min(low) OVER (PARTITION BY symbol ORDER BY date ROWS BETWEEN %d PRECEDING AND CURRENT ROW) as low_senkou
            FROM daily_candles
            WHERE symbol IN ('%s')
              AND date >= '%s' AND date <= '%s'
        ),
        ichimoku_calc AS (
            SELECT 
                symbol, date, close,
                (high_tenkan + low_tenkan) / 2 as tenkan,
                (high_kijun + low_kijun) / 2 as kijun,
                (high_senkou + low_senkou) / 2 as senkou_b
            FROM price_data
        )
        SELECT 
            symbol, date,
            CASE 
                WHEN close > tenkan AND close > kijun AND close > senkou_b THEN 'BUY'
                WHEN close < tenkan AND close < kijun AND close < senkou_b THEN 'SELL'
                ELSE 'NONE'
            END as signal,
            1.0 as strength,
            tenkan, kijun, senkou_b as senkou_b,
            CASE 
                WHEN close > tenkan AND close > kijun THEN 'ABOVE'
                WHEN close < tenkan AND close < kijun THEN 'BELOW'
                ELSE 'INSIDE'
            END as cloud_position
        FROM ichimoku_calc
        WHERE tenkan IS NOT NULL AND kijun IS NOT NULL
        ORDER BY symbol, date
        """;

    @Override
    public String getName() {
        return "ichimoku";
    }

    @Override
    public String buildQuery(List<String> instruments, String fromDate, String toDate, Map<String, Object> params) {
        int tenkanPeriod = (int) params.getOrDefault("tenkan_period", 9);
        int kijunPeriod = (int) params.getOrDefault("kijun_period", 26);
        int senkouPeriod = (int) params.getOrDefault("senkou_b_period", 52);
        String instrumentsStr = String.join("','", instruments);

        return String.format(Locale.US, QUERY_TEMPLATE,
                tenkanPeriod - 1, tenkanPeriod - 1,     // для high_tenkan, low_tenkan
                kijunPeriod - 1, kijunPeriod - 1,       // для high_kijun, low_kijun
                senkouPeriod - 1, senkouPeriod - 1,     // для high_senkou, low_senkou
                instrumentsStr, fromDate, toDate);      // для WHERE
    }

    @Override
    public Map<String, Object> parseParams(Map<String, Object> oscParams, Map<String, Object> trendParams, Map<String, Object> lcParams) {
        int tenkanPeriod = getIntParam(oscParams, "tenkan_period", 9);
        int kijunPeriod = getIntParam(oscParams, "kijun_period", 26);
        int senkouPeriod = getIntParam(oscParams, "senkou_b_period", 52);

        System.out.println("🔍 Ichimoku params: tenkan=" + tenkanPeriod + ", kijun=" + kijunPeriod + ", senkou=" + senkouPeriod);

        return Map.of(
                "tenkan_period", tenkanPeriod,
                "kijun_period", kijunPeriod,
                "senkou_b_period", senkouPeriod
        );
    }

    @Override
    public int getMinDataDays() {
        return 52;
    }

    private int getIntParam(Map<String, Object> params, String key, int defaultValue) {
        if (params == null || !params.containsKey(key)) return defaultValue;
        Object value = params.get(key);
        if (value instanceof Number) return ((Number) value).intValue();
        try { return Integer.parseInt(value.toString()); } catch (NumberFormatException e) { return defaultValue; }
    }
}