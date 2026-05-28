package com.example.Stochastic.orchestration;

import com.fasterxml.jackson.annotation.JsonProperty;

import java.util.Map;

/**
 * Модель сообщения из топика ZapuskStrategiy.
 */
public class ZapuskMessage {

    @JsonProperty("userId")
    private String userId;

    @JsonProperty("strategy")
    private String strategy;

    @JsonProperty("status")
    private String status;

    @JsonProperty("timestamp")
    private String timestamp;

    @JsonProperty("parameters")
    private Map<String, Object> parameters;

    public ZapuskMessage() {}

    public String getUserId() {
        return userId;
    }

    public void setUserId(String userId) {
        this.userId = userId;
    }

    public String getStrategy() {
        return strategy;
    }

    public void setStrategy(String strategy) {
        this.strategy = strategy;
    }

    public String getStatus() {
        return status;
    }

    public void setStatus(String status) {
        this.status = status;
    }

    public String getTimestamp() {
        return timestamp;
    }

    public void setTimestamp(String timestamp) {
        this.timestamp = timestamp;
    }

    public Map<String, Object> getParameters() {
        return parameters;
    }

    public void setParameters(Map<String, Object> parameters) {
        this.parameters = parameters;
    }

    /**
     * Безопасно извлекает числовой параметр с значением по умолчанию.
     */
    public int getIntParam(String key, int defaultValue) {
        if (parameters == null || !parameters.containsKey(key)) return defaultValue;
        Object value = parameters.get(key);
        if (value instanceof Number) return ((Number) value).intValue();
        try {
            return Integer.parseInt(value.toString());
        } catch (NumberFormatException e) {
            return defaultValue;
        }
    }

    /**
     * Безопасно извлекает double параметр с значением по умолчанию.
     */
    public double getDoubleParam(String key, double defaultValue) {
        if (parameters == null || !parameters.containsKey(key)) return defaultValue;
        Object value = parameters.get(key);
        if (value instanceof Number) return ((Number) value).doubleValue();
        try {
            return Double.parseDouble(value.toString());
        } catch (NumberFormatException e) {
            return defaultValue;
        }
    }

    /**
     * Безопасно извлекает boolean параметр с значением по умолчанию.
     */
    public boolean getBooleanParam(String key, boolean defaultValue) {
        if (parameters == null || !parameters.containsKey(key)) return defaultValue;
        Object value = parameters.get(key);
        if (value instanceof Boolean) return (Boolean) value;
        return Boolean.parseBoolean(value.toString());
    }

    @Override
    public String toString() {
        return "ZapuskMessage{" +
                "userId='" + userId + '\'' +
                ", strategy='" + strategy + '\'' +
                ", status='" + status + '\'' +
                ", timestamp='" + timestamp + '\'' +
                '}';
    }
}