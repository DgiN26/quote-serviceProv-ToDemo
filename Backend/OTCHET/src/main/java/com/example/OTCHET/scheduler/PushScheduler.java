package com.example.OTCHET.scheduler;

import com.example.OTCHET.model.DailyData;
import com.example.OTCHET.model.PortfolioSnapshotEvent;
import com.example.OTCHET.model.TradeClosedEvent;
import com.example.OTCHET.service.PortfolioPushBuilder;
import com.example.OTCHET.service.TradesHistoryPushBuilder;
import com.example.OTCHET.timeline.SimulationTimeline;
import com.example.OTCHET.websocket.WebSocketSessionManager;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.scheduling.annotation.EnableScheduling;
import org.springframework.scheduling.annotation.Scheduled;
import org.springframework.stereotype.Component;

import java.util.*;

/**
 * Отправляет Push'и подключенным пользователям каждые 2 минуты.
 * Каждый Push = 1 торговый день.
 */
@Component
@EnableScheduling
public class PushScheduler {

    private static final Logger log = LoggerFactory.getLogger(PushScheduler.class);

    private final WebSocketSessionManager sessionManager;
    private final SimulationTimeline timeline;
    private final PortfolioPushBuilder portfolioBuilder;
    private final TradesHistoryPushBuilder tradesBuilder;

    // userId → strategy → индекс следующего дня для отправки
    private final Map<String, Map<String, Integer>> progressMap = new HashMap<>();

    // userId → strategy → cumulative stats
    private final Map<String, Map<String, CumulativeStats>> statsMap = new HashMap<>();

    public PushScheduler(WebSocketSessionManager sessionManager,
                         SimulationTimeline timeline,
                         PortfolioPushBuilder portfolioBuilder,
                         TradesHistoryPushBuilder tradesBuilder) {
        this.sessionManager = sessionManager;
        this.timeline = timeline;
        this.portfolioBuilder = portfolioBuilder;
        this.tradesBuilder = tradesBuilder;
    }

    /**
     * Каждые 2 минуты отправляет Push'и всем подключенным пользователям.
     */
    @Scheduled(fixedRate = 120000) // 2 минуты = 120000 мс
    public void pushToUsers() {
        if (sessionManager.getConnectedCount() == 0) {
            return;
        }

        log.info("📤 Отправка Push'ей... (подключено: {})", sessionManager.getConnectedCount());

        // TODO: Здесь нужно итерироваться по подключенным пользователям
        // Пока базовая реализация
    }

    /**
     * Возвращает список дней для userId + strategy.
     */
    public List<String> getSortedDays(String userId, String strategy) {
        SortedMap<String, DailyData> days = timeline.getAllDays(userId, strategy);
        return new ArrayList<>(days.keySet());
    }

    /**
     * Возвращает следующий день для отправки.
     */
    public String getNextDay(String userId, String strategy) {
        List<String> days = getSortedDays(userId, strategy);
        if (days.isEmpty()) return null;

        int currentIndex = progressMap
                .computeIfAbsent(userId, k -> new HashMap<>())
                .computeIfAbsent(strategy, k -> 0);

        if (currentIndex >= days.size()) return null;

        String nextDay = days.get(currentIndex);
        progressMap.get(userId).put(strategy, currentIndex + 1);
        return nextDay;
    }

    // Внутренний класс для накопительной статистики
    private static class CumulativeStats {
        int totalTrades;
        int winningTrades;
        int losingTrades;
    }
}