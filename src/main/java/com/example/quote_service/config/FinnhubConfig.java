package com.example.quote_service.config;

import org.springframework.beans.factory.annotation.Value;
import org.springframework.context.annotation.Configuration;

@Configuration
public class FinnhubConfig {

    @Value("${finnhub.api-key:}")
    private String apiKey;

    @Value("${finnhub.ws-url:wss://ws.finnhub.io}")
    private String wsUrl;

    @Value("${finnhub.reconnect-delay-seconds:5}")
    private int reconnectDelaySeconds;

    @Value("${finnhub.max-reconnect-attempts:10}")
    private int maxReconnectAttempts;

    @Value("${finnhub.heartbeat-interval-seconds:30}")
    private int heartbeatIntervalSeconds;

    public String getApiKey() { return apiKey; }
    public String getWsUrl() { return wsUrl; }
    public int getReconnectDelaySeconds() { return reconnectDelaySeconds; }
    public int getMaxReconnectAttempts() { return maxReconnectAttempts; }
    public int getHeartbeatIntervalSeconds() { return heartbeatIntervalSeconds; }
}