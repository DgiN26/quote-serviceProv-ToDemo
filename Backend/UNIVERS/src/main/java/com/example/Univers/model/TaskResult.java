package com.example.Univers.model;

import java.io.Serializable;
import java.util.List;

public class TaskResult implements Serializable {
    private static final long serialVersionUID = 1L;

    private String taskId;
    private String userId;
    private String status;
    private SimulationResult result;        // для обратной совместимости
    private List<SimulationResult> results; // ← НОВОЕ поле для всех результатов
    private String error;
    private String timestamp;

    // Геттеры и сеттеры
    public String getTaskId() { return taskId; }
    public void setTaskId(String taskId) { this.taskId = taskId; }

    public String getUserId() { return userId; }
    public void setUserId(String userId) { this.userId = userId; }

    public String getStatus() { return status; }
    public void setStatus(String status) { this.status = status; }

    public SimulationResult getResult() { return result; }
    public void setResult(SimulationResult result) { this.result = result; }

    public List<SimulationResult> getResults() { return results; }
    public void setResults(List<SimulationResult> results) { this.results = results; }

    public String getError() { return error; }
    public void setError(String error) { this.error = error; }

    public String getTimestamp() { return timestamp; }
    public void setTimestamp(String timestamp) { this.timestamp = timestamp; }
}