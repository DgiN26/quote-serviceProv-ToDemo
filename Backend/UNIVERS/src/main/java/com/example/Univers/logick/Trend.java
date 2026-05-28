/*
package com.example.Univers.logick;

import com.example.Univers.logick.strategii.Strategy;
import java.util.*;

*/
/**
 * Trend — универсальный определитель тренда.
 *//*

public class Trend {

    private final Map<String, Strategy> strategies;

    public Trend(List<Strategy> strategyList) {
        strategies = new HashMap<>();
        for (Strategy s : strategyList) {
            strategies.put(s.getName(), s);
        }
    }

    */
/**
     * Рассчитывает тренд для всех дней и всех символов.
     *//*

    public Map<String, Map<String, String>> calculateAllFromData(
            Map<String, DailyHistory> allData,
            String strategyName,
            Map<String, Object> params) {

        Strategy strategy = strategies.get(strategyName);
        if (strategy == null) {
            System.err.println("❌ Unknown strategy: " + strategyName);
            return Collections.emptyMap();
        }

        Map<String, Map<String, String>> allTrends = new LinkedHashMap<>();
        int trendPeriod = getIntParam(params, "trend_period", 4);

        for (Map.Entry<String, DailyHistory> entry : allData.entrySet()) {
            String symbol = entry.getKey();
            DailyHistory data = entry.getValue();

            if (data.size() < trendPeriod) continue;

            Map<String, String> symbolTrends = new LinkedHashMap<>();

            for (int i = trendPeriod - 1; i < data.size(); i++) {
                String date = data.dates.get(i);

                List<Double> window = new ArrayList<>();
                for (int j = i - trendPeriod + 1; j <= i; j++) {
                    window.add(data.closes.get(j));
                }

                String trend = strategy.calculateTrend(window, params);
                symbolTrends.put(date, trend);
            }

            if (!symbolTrends.isEmpty()) {
                allTrends.put(symbol, symbolTrends);
            }
        }

        System.out.println("   📊 Trend: рассчитано для " + allTrends.size() + " символов");
        return allTrends;
    }

    private int getIntParam(Map<String, Object> params, String key, int defaultValue) {
        if (params == null || !params.containsKey(key)) return defaultValue;
        Object value = params.get(key);
        if (value instanceof Number) return ((Number) value).intValue();
        try { return Integer.parseInt(value.toString()); } catch (NumberFormatException e) { return defaultValue; }
    }
}*/
