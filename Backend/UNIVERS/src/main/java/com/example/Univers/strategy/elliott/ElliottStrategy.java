package com.example.Univers.strategy.elliott;

import com.example.Univers.service.DataLoadService;
import com.example.Univers.strategy.Strategy;
import org.springframework.stereotype.Component;

import java.util.*;

@Component
public class ElliottStrategy implements Strategy {

    private final Map<String, String> sqlCache = new HashMap<>();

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
                    WHEN change_pct > %s AND change_pct > lagInFrame(change_pct, 1, 0) OVER (PARTITION BY symbol ORDER BY date) 
                        THEN 'IMPULSE_UP'
                    WHEN change_pct < -%s AND change_pct < lagInFrame(change_pct, 1, 0) OVER (PARTITION BY symbol ORDER BY date) 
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
                    OVER (PARTITION BY symbol ORDER BY date ROWS BETWEEN %d PRECEDING AND CURRENT ROW) as impulse_count
            FROM wave_detection
        )
        SELECT 
            symbol, date,
            wave_type,
            wave_strength,
            impulse_count,
            CASE 
                WHEN wave_type = 'IMPULSE_UP' AND impulse_count >= 3 THEN 'BUY'
                WHEN wave_type = 'IMPULSE_DOWN' AND impulse_count >= 3 THEN 'SELL'
                ELSE 'NONE'
            END as signal,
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
    public boolean isOscelytorRequired() {
        return true;
    }

    @Override
    public String getOscelytorSQL(Map<String, Object> params) {
        final double minAmplitude = getDoubleParam(params, "min_wave_amplitude", 2.0);
        final int lookback = getIntParam(params, "min_wave_lookback", 5);

        String fromDate = (String) params.get("fromDate");
        String toDate = (String) params.get("toDate");

        if (fromDate == null || toDate == null) {
            throw new IllegalArgumentException("fromDate and toDate must be provided in params");
        }

        @SuppressWarnings("unchecked")
        List<String> instruments = (List<String>) params.get("instruments");
        if (instruments == null || instruments.isEmpty()) {
            instruments = List.of("ALL");
        }
        final String instrumentsStr = String.join("','", instruments);

        final String minAmplitudeStr = String.valueOf(minAmplitude).replace(',', '.');
        final String finalFromDate = fromDate;
        final String finalToDate = toDate;

        String startDate = fromDate;
        try {
            java.time.LocalDate start = java.time.LocalDate.parse(fromDate);
            start = start.minusDays(lookback + 1);
            startDate = start.toString();
        } catch (Exception ignored) {}
        final String finalStartDate = startDate;

        final String key = "elliott_" + minAmplitudeStr + "_" + lookback + "_" + instrumentsStr.hashCode();
        return sqlCache.computeIfAbsent(key, k ->
                String.format(Locale.US, QUERY_TEMPLATE,
                        instrumentsStr, finalStartDate, finalToDate,
                        minAmplitudeStr, minAmplitudeStr,
                        lookback)
        );
    }

    @Override
    public boolean isTrendRequired() {
        return false;
    }

    @Override
    public Map<String, Map<String, Map<String, Object>>> calculateLC(
            Map<String, DataLoadService.DailyHistory> allData,
            Map<String, Map<String, Map<String, Object>>> oscResult,
            Map<String, Map<String, String>> trendResult,
            Map<String, Object> params) {

        final String fromDate = (String) params.get("fromDate");
        final String toDate = (String) params.get("toDate");

        if (fromDate == null || toDate == null) {
            System.err.println("⚠️ Elliott: fromDate or toDate is null");
            return Collections.emptyMap();
        }

        Map<String, Map<String, Map<String, Object>>> result = new LinkedHashMap<>();

        for (Map.Entry<String, Map<String, Map<String, Object>>> entry : oscResult.entrySet()) {
            String symbol = entry.getKey();
            Map<String, Map<String, Object>> symbolOsc = entry.getValue();
            Map<String, Map<String, Object>> symbolLC = new LinkedHashMap<>();

            DataLoadService.DailyHistory data = allData.get(symbol);
            if (data == null) continue;

            List<String> dates = new ArrayList<>(symbolOsc.keySet());

            for (int i = 0; i < dates.size(); i++) {
                String date = dates.get(i);

                if (date.compareTo(fromDate) < 0 || date.compareTo(toDate) > 0) continue;

                Map<String, Object> osc = symbolOsc.get(date);

                String signal = (String) osc.get("signal");
                double waveStrength = ((Number) osc.get("wave_strength")).doubleValue();

                // Проверка Фибоначчи
                double fibRatio = 0.0;
                boolean fibOk = false;

                if (i >= 2) {
                    String prevDate1 = dates.get(i - 1);
                    String prevDate2 = dates.get(i - 2);

                    Map<String, Object> osc1 = symbolOsc.get(prevDate1);
                    Map<String, Object> osc2 = symbolOsc.get(prevDate2);

                    if (osc1 != null && osc2 != null) {
                        double waveA = ((Number) osc2.get("wave_strength")).doubleValue();
                        double waveC = ((Number) osc.get("wave_strength")).doubleValue();
                        if (waveA > 0) {
                            fibRatio = waveC / waveA;
                            double[] fibLevels = {0.382, 0.5, 0.618, 0.786, 1.0, 1.272, 1.618};
                            double tolerance = 0.15;
                            for (double level : fibLevels) {
                                if (Math.abs(fibRatio - level) < tolerance) {
                                    fibOk = true;
                                    break;
                                }
                            }
                        }
                    }
                }

                if (fibOk && !"NONE".equals(signal)) {
                    signal = "STRONG_" + signal;
                }

                Map<String, Object> lc = new LinkedHashMap<>(osc);
                lc.put("fib_ratio", fibRatio);
                lc.put("fib_ok", fibOk);
                lc.put("signal", signal != null ? signal : "NONE");
                lc.put("strength", "NONE".equals(signal) ? 0.0 : (fibOk ? 1.5 : 1.0));

                symbolLC.put(date, lc);
            }

            if (!symbolLC.isEmpty()) {
                result.put(symbol, symbolLC);
            }
        }

        System.out.println("   📊 Elliott LC: рассчитано для " + result.size() + " символов");
        return result;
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