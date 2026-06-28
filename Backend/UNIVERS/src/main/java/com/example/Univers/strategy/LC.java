package com.example.Univers.logick;

import com.example.Univers.model.Signal;
import com.example.Univers.service.CacheService;
import com.example.Univers.service.DataLoadService;
import com.example.Univers.strategy.Strategy;
import com.fasterxml.jackson.core.type.TypeReference;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.stereotype.Component;

import java.util.*;

@Component
public class LC {

    @Autowired(required = false)
    private CacheService cacheService;

    /**
     * Возвращает Map<symbol, Map<date, Map<strategyName, Signal>>>
     * для ОДНОЙ стратегии (добавляет strategyName в мапку)
     */
    public Map<String, Map<String, Map<String, Signal>>> calculate(
            Map<String, DataLoadService.DailyHistory> allData,
            Strategy strategy,
            Map<String, Map<String, Map<String, Object>>> oscResult,
            Map<String, Map<String, String>> trendResult,
            Map<String, Object> params,
            String strategyName
    ) {
        // 1. Кеш с TypeReference для правильной десериализации
        String cacheKey = "lc:" + strategy.getName() + ":" + params.hashCode();
        if (cacheService != null) {
            try {
                Map<String, Map<String, Map<String, Signal>>> cached =
                        cacheService.get(cacheKey, new TypeReference<Map<String, Map<String, Map<String, Signal>>>>() {});
                if (cached != null) {
                    System.out.println("📦 LC cache HIT: " + cacheKey);
                    return cached;
                }
            } catch (Exception e) {
                System.out.println("⚠️ LC cache read error: " + e.getMessage());
            }
        }

        // 2. Получаем сырой результат от стратегии
        Map<String, Map<String, Map<String, Object>>> rawResult =
                strategy.calculateLC(allData, oscResult, trendResult, params);

        // 3. Преобразуем в Map<symbol, Map<date, Map<strategyName, Signal>>>
        Map<String, Map<String, Map<String, Signal>>> result = new LinkedHashMap<>();

        for (Map.Entry<String, Map<String, Map<String, Object>>> symbolEntry : rawResult.entrySet()) {
            String symbol = symbolEntry.getKey();
            Map<String, Map<String, Signal>> dateMap = new LinkedHashMap<>();

            for (Map.Entry<String, Map<String, Object>> dayEntry : symbolEntry.getValue().entrySet()) {
                String date = dayEntry.getKey();
                Map<String, Object> lcData = dayEntry.getValue();

                Signal signal = new Signal();
                signal.setSymbol(symbol);
                signal.setDate(date);
                signal.setSignalType((String) lcData.getOrDefault("signal", "NONE"));
                signal.setStrength((Double) lcData.getOrDefault("strength", 1.0));

                // Копируем остальные поля
                copyLcDataToSignal(lcData, signal);

                // Кладём под ключом strategyName
                Map<String, Signal> strategySignalMap = new HashMap<>();
                strategySignalMap.put(strategyName, signal);
                dateMap.put(date, strategySignalMap);
            }

            if (!dateMap.isEmpty()) {
                result.put(symbol, dateMap);
            }
        }

        // 4. Сохраняем в кеш
        if (cacheService != null && result != null && !result.isEmpty()) {
            try {
                cacheService.put(cacheKey, result, 3600);
                System.out.println("📦 LC cache MISS, saved: " + cacheKey);
            } catch (Exception e) {
                System.out.println("⚠️ LC cache save error: " + e.getMessage());
            }
        }

        return result != null ? result : Collections.emptyMap();
    }

    private void copyLcDataToSignal(Map<String, Object> lcData, Signal signal) {
        // RSI
        if (lcData.containsKey("rsi")) {
            Number val = (Number) lcData.get("rsi");
            signal.setRsi(val.doubleValue());
        }
        if (lcData.containsKey("zone")) {
            signal.setZone((String) lcData.get("zone"));
        }

        // MACD
        if (lcData.containsKey("macd_line")) {
            Number val = (Number) lcData.get("macd_line");
            signal.setMacdLine(val.doubleValue());
        }
        if (lcData.containsKey("signal_line")) {
            Number val = (Number) lcData.get("signal_line");
            signal.setSignalLine(val.doubleValue());
        }
        if (lcData.containsKey("histogram")) {
            Number val = (Number) lcData.get("histogram");
            signal.setHistogram(val.doubleValue());
        }

        // Bollinger
        if (lcData.containsKey("upper_band")) {
            Number val = (Number) lcData.get("upper_band");
            signal.setUpperBand(val.doubleValue());
        }
        if (lcData.containsKey("middle_band")) {
            Number val = (Number) lcData.get("middle_band");
            signal.setMiddleBand(val.doubleValue());
        }
        if (lcData.containsKey("lower_band")) {
            Number val = (Number) lcData.get("lower_band");
            signal.setLowerBand(val.doubleValue());
        }

        // Stochastic
        if (lcData.containsKey("slow_k")) {
            Number val = (Number) lcData.get("slow_k");
            signal.setSlowK(val.doubleValue());
        }
        if (lcData.containsKey("slow_d")) {
            Number val = (Number) lcData.get("slow_d");
            signal.setSlowD(val.doubleValue());
        }
        if (lcData.containsKey("cross_type")) {
            signal.setCrossType((String) lcData.get("cross_type"));
        }

        // MA Cross
        if (lcData.containsKey("ma_fast")) {
            Number val = (Number) lcData.get("ma_fast");
            signal.setMaFast(val.doubleValue());
        }
        if (lcData.containsKey("ma_slow")) {
            Number val = (Number) lcData.get("ma_slow");
            signal.setMaSlow(val.doubleValue());
        }

        // Turtle
        if (lcData.containsKey("high_entry")) {
            Number val = (Number) lcData.get("high_entry");
            signal.setHighEntry(val.doubleValue());
        }
        if (lcData.containsKey("low_entry")) {
            Number val = (Number) lcData.get("low_entry");
            signal.setLowEntry(val.doubleValue());
        }
        if (lcData.containsKey("high_exit")) {
            Number val = (Number) lcData.get("high_exit");
            signal.setHighExit(val.doubleValue());
        }
        if (lcData.containsKey("low_exit")) {
            Number val = (Number) lcData.get("low_exit");
            signal.setLowExit(val.doubleValue());
        }

        // Keltner
        if (lcData.containsKey("keltner_upper")) {
            Number val = (Number) lcData.get("keltner_upper");
            signal.setKeltnerUpper(val.doubleValue());
        }
        if (lcData.containsKey("keltner_middle")) {
            Number val = (Number) lcData.get("keltner_middle");
            signal.setKeltnerMiddle(val.doubleValue());
        }
        if (lcData.containsKey("keltner_lower")) {
            Number val = (Number) lcData.get("keltner_lower");
            signal.setKeltnerLower(val.doubleValue());
        }
        if (lcData.containsKey("atr")) {
            Number val = (Number) lcData.get("atr");
            signal.setAtr(val.doubleValue());
        }

        // ADX
        if (lcData.containsKey("plus_di")) {
            Number val = (Number) lcData.get("plus_di");
            signal.setPlusDi(val.doubleValue());
        }
        if (lcData.containsKey("minus_di")) {
            Number val = (Number) lcData.get("minus_di");
            signal.setMinusDi(val.doubleValue());
        }
        if (lcData.containsKey("adx")) {
            Number val = (Number) lcData.get("adx");
            signal.setAdx(val.doubleValue());
        }
        if (lcData.containsKey("direction")) {
            signal.setDirection((String) lcData.get("direction"));
        }

        // Ichimoku
        if (lcData.containsKey("tenkan")) {
            Number val = (Number) lcData.get("tenkan");
            signal.setTenkan(val.doubleValue());
        }
        if (lcData.containsKey("kijun")) {
            Number val = (Number) lcData.get("kijun");
            signal.setKijun(val.doubleValue());
        }
        if (lcData.containsKey("senkou_a")) {
            Number val = (Number) lcData.get("senkou_a");
            signal.setSenkouA(val.doubleValue());
        }
        if (lcData.containsKey("senkou_b")) {
            Number val = (Number) lcData.get("senkou_b");
            signal.setSenkouB(val.doubleValue());
        }
        if (lcData.containsKey("cloud_position")) {
            signal.setCloudPosition((String) lcData.get("cloud_position"));
        }

        // Elliott
        if (lcData.containsKey("fib_ratio")) {
            Number val = (Number) lcData.get("fib_ratio");
            signal.setFibRatio(val.doubleValue());
        }
        if (lcData.containsKey("fib_ok")) {
            signal.setFibOk((Boolean) lcData.get("fib_ok"));
        }
        if (lcData.containsKey("wave_type")) {
            signal.setWaveType((String) lcData.get("wave_type"));
        }
        if (lcData.containsKey("wave_phase")) {
            signal.setWavePhase((String) lcData.get("wave_phase"));
        }

        // Trend / Divergence
        if (lcData.containsKey("trend")) {
            signal.setTrend((String) lcData.get("trend"));
        }
        if (lcData.containsKey("divergence")) {
            signal.setDirection((String) lcData.get("divergence"));
        }
    }
}