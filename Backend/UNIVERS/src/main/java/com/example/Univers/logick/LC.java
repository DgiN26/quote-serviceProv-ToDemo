/*
package com.example.Univers.logick;

import com.example.Univers.logick.strategii.Strategy;
import java.util.*;

*/
/**
 * LC — универсальный Level Calculator.
 *//*

public class LC {

    private final Map<String, Strategy> strategies;

    public LC(List<Strategy> strategyList) {
        strategies = new HashMap<>();
        for (Strategy s : strategyList) {
            strategies.put(s.getName(), s);
        }
    }

    */
/**
     * Рассчитывает сигналы для всех дней и всех символов.
     *//*

    public Map<String, Map<String, Map<String, Object>>> calculateAllFromData(
            Map<String, DailyHistory> allData,
            String strategyName,
            Map<String, Object> params,
            Map<String, Map<String, Map<String, Object>>> oscAllResults,
            Map<String, Map<String, String>> trendAllResults) {

        Strategy strategy = strategies.get(strategyName);
        if (strategy == null) return Collections.emptyMap();

        Map<String, Map<String, Map<String, Object>>> allResults = new LinkedHashMap<>();

        for (Map.Entry<String, DailyHistory> entry : allData.entrySet()) {
            String symbol = entry.getKey();
            DailyHistory data = entry.getValue();

            Map<String, Map<String, Object>> symbolOscResults = oscAllResults.get(symbol);
            Map<String, String> symbolTrends = trendAllResults.get(symbol);

            if (symbolOscResults == null || data.size() < 20) continue;

            Map<String, Map<String, Object>> symbolResults = new LinkedHashMap<>();

            for (int i = 19; i < data.size(); i++) {
                String date = data.dates.get(i);

                Map<String, Object> oscResult = symbolOscResults.get(date);
                if (oscResult == null) continue;

                String trend = symbolTrends != null ?
                        symbolTrends.getOrDefault(date, "NEUTRAL") : "NEUTRAL";

                List<Double> highsWindow = new ArrayList<>(data.highs.subList(0, i + 1));
                List<Double> lowsWindow = new ArrayList<>(data.lows.subList(0, i + 1));
                List<Double> closesWindow = new ArrayList<>(data.closes.subList(0, i + 1));

                Map<String, Object> lcResult = strategy.calculateLC(
                        highsWindow, lowsWindow, closesWindow, oscResult, trend, params);

                if (!lcResult.isEmpty()) {
                    symbolResults.put(date, lcResult);
                }
            }

            if (!symbolResults.isEmpty()) {
                allResults.put(symbol, symbolResults);
            }
        }

        System.out.println("   📊 LC: рассчитано для " + allResults.size() + " символов");
        return allResults;
    }
}*/
