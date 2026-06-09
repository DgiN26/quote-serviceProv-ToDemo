package com.example.Univers.model;

import java.io.Serializable;
import java.util.Map;

public class CalculationTask implements Serializable {
    private static final long serialVersionUID = 1L;

    private String taskId;
    private String userId;
    private String strategyName;
    private Map<String, Object> strategyConfig;
    private CalculationRequest request;
    private long timestamp;

    // Геттеры и сеттеры
    public String getTaskId() { return taskId; }
    public void setTaskId(String taskId) { this.taskId = taskId; }

    public String getUserId() { return userId; }
    public void setUserId(String userId) { this.userId = userId; }

    public String getStrategyName() { return strategyName; }
    public void setStrategyName(String strategyName) { this.strategyName = strategyName; }

    public Map<String, Object> getStrategyConfig() { return strategyConfig; }
    public void setStrategyConfig(Map<String, Object> strategyConfig) { this.strategyConfig = strategyConfig; }

    public CalculationRequest getRequest() { return request; }
    public void setRequest(CalculationRequest request) { this.request = request; }

    public long getTimestamp() { return timestamp; }
    public void setTimestamp(long timestamp) { this.timestamp = timestamp; }
}