package com.example.OTCHET.websocket;

import com.example.OTCHET.timeline.SimulationTimeline;
import com.example.OTCHET.model.DailyData;
import com.example.OTCHET.service.PortfolioPushBuilder;
import com.example.OTCHET.service.TradesHistoryPushBuilder;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.stereotype.Component;
import org.springframework.web.socket.*;
import org.springframework.web.socket.handler.TextWebSocketHandler;

import java.net.URI;
import java.util.*;

@Component
public class OtchetWebSocketHandler extends TextWebSocketHandler {

    private static final Logger log = LoggerFactory.getLogger(OtchetWebSocketHandler.class);

    private final WebSocketSessionManager sessionManager;
    private final SimulationTimeline timeline;
    private final PortfolioPushBuilder portfolioBuilder;
    private final TradesHistoryPushBuilder tradesBuilder;

    public OtchetWebSocketHandler(WebSocketSessionManager sessionManager,
                                  SimulationTimeline timeline,
                                  PortfolioPushBuilder portfolioBuilder,
                                  TradesHistoryPushBuilder tradesBuilder) {
        this.sessionManager = sessionManager;
        this.timeline = timeline;
        this.portfolioBuilder = portfolioBuilder;
        this.tradesBuilder = tradesBuilder;
    }

    @Override
    public void afterConnectionEstablished(WebSocketSession session) throws Exception {
        URI uri = session.getUri();
        String path = uri.getPath();
        String[] parts = path.split("/");
        String userId = parts[parts.length - 1];

        sessionManager.registerSession(userId, session);
        session.getAttributes().put("userId", userId);

        log.info("📡 WebSocket подключен: userId={}, ждем загрузки данных...", userId);

        // Запускаем быструю прокрутку в отдельном потоке с задержкой
        new Thread(() -> {
            try {
                // Ждем 5 секунд, чтобы Kafka Consumer успел загрузить данные
                Thread.sleep(5000);
                fastForwardHistory(session, userId);
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
            } catch (Exception e) {
                log.error("Ошибка при быстрой прокрутке: {}", e.getMessage());
            }
        }).start();
    }

    @Override
    public void afterConnectionClosed(WebSocketSession session, CloseStatus status) {
        String userId = (String) session.getAttributes().get("userId");
        if (userId != null) {
            sessionManager.removeSession(userId);
        }
    }

    @Override
    public void handleTransportError(WebSocketSession session, Throwable exception) {
        log.error("Ошибка WebSocket: {}", exception.getMessage());
        String userId = (String) session.getAttributes().get("userId");
        if (userId != null) {
            sessionManager.removeSession(userId);
        }
    }

    private void fastForwardHistory(WebSocketSession session, String userId) {
        Set<String> strategies = timeline.getStrategies(userId);

        if (strategies.isEmpty()) {
            log.info("Нет данных для быстрой прокрутки: userId={}", userId);
            sendMessageSafely(session, "{\"тип\":\"СТАТУС\",\"сообщение\":\"Нет данных для отображения\"}");
            return;
        }

        String strategy = strategies.iterator().next();
        SortedMap<String, DailyData> allDays = timeline.getAllDays(userId, strategy);

        if (allDays.isEmpty()) {
            log.info("Нет данных для быстрой прокрутки: userId={}, strategy={}", userId, strategy);
            sendMessageSafely(session, "{\"тип\":\"СТАТУС\",\"сообщение\":\"Нет данных для отображения\"}");
            return;
        }

        int totalDays = allDays.size();
        int totalMinutes = totalDays * 2;
        log.info("⚡ Быстрая прокрутка: {} дней ({} минут) для userId={}",
                totalDays, totalMinutes, userId);

        // Отправляем статус начала
        sendMessageSafely(session, String.format(
                "{\"тип\":\"СТАТУС\",\"сообщение\":\"Начинаем быструю прокрутку: %d дней (%d минут)\"}",
                totalDays, totalMinutes));

        int dayNumber = 0;
        for (Map.Entry<String, DailyData> entry : allDays.entrySet()) {
            if (!session.isOpen()) {
                log.info("Сессия закрыта, остановка быстрой прокрутки на дне {}", dayNumber);
                return;
            }

            dayNumber++;
            String marketDate = entry.getKey();
            DailyData dailyData = entry.getValue();

            // Push 1: Состояние портфеля
            if (dailyData.getPortfolioSnapshot() != null) {
                String portfolioJson = portfolioBuilder.buildPortfolioUpdate(
                        marketDate, dailyData.getPortfolioSnapshot(),
                        dailyData.getCumulativeTrades(), dayNumber);
                sendMessageSafely(session, portfolioJson);
            }

            // Push 2: История сделок
            if (!dailyData.getTrades().isEmpty()) {
                String tradesJson = tradesBuilder.buildTradesHistory(
                        marketDate, dailyData.getTrades(),
                        dailyData.getCumulativeTrades(),
                        dailyData.getCumulativeWinningTrades(),
                        dailyData.getCumulativeLosingTrades(),
                        dayNumber);
                sendMessageSafely(session, tradesJson);
            }

            // Ждем 2 минуты перед следующим днем (только если не последний день)
            if (dayNumber < totalDays) {
                log.debug("День {}/{} отправлен, ждем 2 минуты...", dayNumber, totalDays);
                sleepMs(120000); // 2 минуты = 120000 мс
            }
        }

        log.info("✅ Быстрая прокрутка завершена для userId={}, отправлено {} дней", userId, dayNumber);
        sendMessageSafely(session, String.format(
                "{\"тип\":\"СТАТУС\",\"сообщение\":\"Быстрая прокрутка завершена: %d дней\",\"всегоДней\":%d}",
                dayNumber, dayNumber));
    }

    private void sendMessageSafely(WebSocketSession session, String message) {
        try {
            if (session.isOpen()) {
                synchronized (session) {
                    session.sendMessage(new TextMessage(message));
                }
            }
        } catch (Exception e) {
            log.error("Ошибка отправки сообщения: {}", e.getMessage());
        }
    }

    private void sleepMs(int ms) {
        try {
            Thread.sleep(ms);
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
        }
    }
}