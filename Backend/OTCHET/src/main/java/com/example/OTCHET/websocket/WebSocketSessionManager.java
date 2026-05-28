package com.example.OTCHET.websocket;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.stereotype.Component;
import org.springframework.web.socket.TextMessage;
import org.springframework.web.socket.WebSocketSession;

import java.io.IOException;
import java.util.Map;
import java.util.concurrent.ConcurrentHashMap;

/**
 * Управляет WebSocket соединениями пользователей.
 * Ключ: userId
 */
@Component
public class WebSocketSessionManager {

    private static final Logger log = LoggerFactory.getLogger(WebSocketSessionManager.class);

    // userId → WebSocketSession
    private final Map<String, WebSocketSession> sessions = new ConcurrentHashMap<>();

    /**
     * Регистрирует новое соединение.
     */
    public void registerSession(String userId, WebSocketSession session) {
        WebSocketSession old = sessions.put(userId, session);
        if (old != null && old.isOpen()) {
            try {
                old.close();
            } catch (IOException e) {
                log.warn("Ошибка при закрытии старой сессии для {}", userId);
            }
        }
        log.info("✅ WebSocket подключен: userId={}, sessionId={}", userId, session.getId());
    }

    /**
     * Удаляет соединение.
     */
    public void removeSession(String userId) {
        sessions.remove(userId);
        log.info("❌ WebSocket отключен: userId={}", userId);
    }

    /**
     * Отправляет сообщение пользователю.
     */
    public void sendToUser(String userId, String message) {
        WebSocketSession session = sessions.get(userId);
        if (session != null && session.isOpen()) {
            try {
                synchronized (session) {
                    session.sendMessage(new TextMessage(message));
                }
            } catch (IOException e) {
                log.error("Ошибка отправки сообщения пользователю {}: {}", userId, e.getMessage());
                removeSession(userId);
            }
        } else {
            log.debug("Пользователь {} не подключен, сообщение пропущено", userId);
        }
    }

    /**
     * Проверяет, подключен ли пользователь.
     */
    public boolean isUserConnected(String userId) {
        WebSocketSession session = sessions.get(userId);
        return session != null && session.isOpen();
    }

    /**
     * Возвращает всех подключенных пользователей.
     */
    public int getConnectedCount() {
        return sessions.size();
    }
}