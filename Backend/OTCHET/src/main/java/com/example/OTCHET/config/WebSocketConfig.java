package com.example.OTCHET.config;

import com.example.OTCHET.service.PortfolioPushBuilder;
import com.example.OTCHET.service.TradesHistoryPushBuilder;
import com.example.OTCHET.timeline.SimulationTimeline;
import com.example.OTCHET.websocket.OtchetWebSocketHandler;
import com.example.OTCHET.websocket.WebSocketSessionManager;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import org.springframework.web.socket.config.annotation.EnableWebSocket;
import org.springframework.web.socket.config.annotation.WebSocketConfigurer;
import org.springframework.web.socket.config.annotation.WebSocketHandlerRegistry;

@Configuration
@EnableWebSocket
public class WebSocketConfig implements WebSocketConfigurer {

    private final WebSocketSessionManager sessionManager;
    private final SimulationTimeline timeline;
    private final PortfolioPushBuilder portfolioBuilder;
    private final TradesHistoryPushBuilder tradesBuilder;

    // Внедряем ВСЕ зависимости через конструктор
    public WebSocketConfig(WebSocketSessionManager sessionManager,
                           SimulationTimeline timeline,
                           PortfolioPushBuilder portfolioBuilder,
                           TradesHistoryPushBuilder tradesBuilder) {
        this.sessionManager = sessionManager;
        this.timeline = timeline;
        this.portfolioBuilder = portfolioBuilder;
        this.tradesBuilder = tradesBuilder;
    }

    @Override
    public void registerWebSocketHandlers(WebSocketHandlerRegistry registry) {
        registry.addHandler(otchetWebSocketHandler(), "/ws/{userId}")
                .setAllowedOrigins("*");
    }

    @Bean
    public OtchetWebSocketHandler otchetWebSocketHandler() {
        // Передаем все 4 аргумента
        return new OtchetWebSocketHandler(sessionManager, timeline, portfolioBuilder, tradesBuilder);
    }
}