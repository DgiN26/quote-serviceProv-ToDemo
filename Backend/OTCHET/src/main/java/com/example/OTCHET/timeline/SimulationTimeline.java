package com.example.OTCHET.timeline;

import com.example.OTCHET.model.DailyData;
import com.example.OTCHET.model.PortfolioSnapshotEvent;
import com.example.OTCHET.model.TradeClosedEvent;
import org.springframework.stereotype.Component;

import java.util.*;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.ConcurrentSkipListMap;

/**
 * Хранилище всех событий, сгруппированных по userId → strategy → marketDate.
 * Thread-safe.
 */
@Component
public class SimulationTimeline {

    // userId → (strategy → (marketDate → DailyData))
    private final Map<String, Map<String, SortedMap<String, DailyData>>> data =
            new ConcurrentHashMap<>();

    /**
     * Добавляет событие TRADE_CLOSED.
     */
    public void addTradeClosed(String userId, String strategy, TradeClosedEvent event) {
        DailyData dailyData = getOrCreateDailyData(userId, strategy, event.getMarketDate());
        dailyData.addTrade(event);
    }

    /**
     * Добавляет/обновляет PORTFOLIO_SNAPSHOT (последний за день).
     */
    public void addPortfolioSnapshot(String userId, String strategy, PortfolioSnapshotEvent event) {
        DailyData dailyData = getOrCreateDailyData(userId, strategy, event.getMarketDate());
        dailyData.setPortfolioSnapshot(event);
    }

    /**
     * Возвращает все DailyData для userId + strategy, отсортированные по дате.
     */
    public SortedMap<String, DailyData> getAllDays(String userId, String strategy) {
        Map<String, SortedMap<String, DailyData>> strategyMap = data.get(userId);
        if (strategyMap == null) return Collections.emptySortedMap();

        SortedMap<String, DailyData> days = strategyMap.get(strategy);
        return days != null ? days : Collections.emptySortedMap();
    }

    /**
     * Возвращает один день.
     */
    public DailyData getDailyData(String userId, String strategy, String marketDate) {
        Map<String, SortedMap<String, DailyData>> strategyMap = data.get(userId);
        if (strategyMap == null) return null;

        SortedMap<String, DailyData> days = strategyMap.get(strategy);
        return days != null ? days.get(marketDate) : null;
    }

    /**
     * Возвращает все стратегии для userId.
     */
    public Set<String> getStrategies(String userId) {
        Map<String, SortedMap<String, DailyData>> strategyMap = data.get(userId);
        return strategyMap != null ? strategyMap.keySet() : Collections.emptySet();
    }

    private DailyData getOrCreateDailyData(String userId, String strategy, String marketDate) {
        Map<String, SortedMap<String, DailyData>> strategyMap =
                data.computeIfAbsent(userId, k -> new ConcurrentHashMap<>());

        SortedMap<String, DailyData> days =
                strategyMap.computeIfAbsent(strategy, k -> new ConcurrentSkipListMap<>());

        return days.computeIfAbsent(marketDate, k -> new DailyData(marketDate));
    }
}