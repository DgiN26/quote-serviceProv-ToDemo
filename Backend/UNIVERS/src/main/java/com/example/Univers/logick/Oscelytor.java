/*
package com.example.Univers.logick;

import com.example.Univers.logick.strategii.Strategy;
import java.util.*;

*/
/**
 * Oscelytor — универсальный диспетчер.
 * Возвращает ВСЕ уровни по дням: Map<symbol, Map<date, Map<indicator, value>>>
 *//*

public class Oscelytor {

    private final Map<String, Strategy> strategies;

    public Oscelytor(List<Strategy> strategyList) {
        strategies = new HashMap<>();
        for (Strategy s : strategyList) {
            strategies.put(s.getName(), s);
        }
    }

    */
/**
     * Рассчитывает индикатор для всех дней и всех символов,
     * используя ПРЕДЗАГРУЖЕННЫЕ дневные свечи.
     *//*

    public Map<String, Map<String, Map<String, Object>>> calculateAllFromData(
            Map<String, DailyHistory> allData,
            String strategyName,
            Map<String, Object> params) {

        Strategy strategy = strategies.get(strategyName);
        if (strategy == null) {
            System.err.println("❌ Unknown strategy: " + strategyName);
            return Collections.emptyMap();
        }

        Map<String, Map<String, Map<String, Object>>> allResults = new LinkedHashMap<>();

        for (Map.Entry<String, DailyHistory> entry : allData.entrySet()) {
            String symbol = entry.getKey();
            DailyHistory data = entry.getValue();

            if (data.size() < 14) continue;

            Map<String, Map<String, Object>> symbolResults = new LinkedHashMap<>();

            for (int i = 13; i < data.size(); i++) {
                String date = data.dates.get(i);

                List<Double> highsWindow = new ArrayList<>(data.highs.subList(0, i + 1));
                List<Double> lowsWindow = new ArrayList<>(data.lows.subList(0, i + 1));
                List<Double> closesWindow = new ArrayList<>(data.closes.subList(0, i + 1));

                Map<String, Object> result = strategy.calculateOscelytor(highsWindow, lowsWindow, closesWindow, params);

                if (!result.isEmpty()) {
                    result.remove("k_list");
                    result.remove("d_list");
                    result.remove("slow_k_list");
                    result.remove("rsi_list");
                    result.remove("ma_list");
                    result.remove("macd_list");
                    result.remove("signal_list");
                    symbolResults.put(date, result);
                }
            }

            if (!symbolResults.isEmpty()) {
                allResults.put(symbol, symbolResults);
            }
        }

        System.out.println("   📊 Oscelytor: рассчитано для " + allResults.size() + " символов");
        return allResults;
    }
}*/
