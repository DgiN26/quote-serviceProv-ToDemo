package com.example.Univers.service;

import com.example.Univers.config.ClickHouseConfig;
import com.example.Univers.model.*;
import com.fasterxml.jackson.databind.ObjectMapper;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.data.redis.connection.Message;
import org.springframework.data.redis.connection.MessageListener;
import org.springframework.stereotype.Service;

import java.sql.Connection;
import java.time.LocalDateTime;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;

@Service
public class RedisTaskListener implements MessageListener {

    @Autowired
    private OrchestratorService orchestratorService;

    @Autowired
    private RedisPublisher redisPublisher;

    @Autowired
    private ClickHouseConfig clickHouseConfig;

    @Autowired
    private ObjectMapper objectMapper;

    @Autowired
    private CacheService cacheService;

    @Value("${redis.cache.enabled:true}")
    private boolean cacheEnabled;

    @Override
    @SuppressWarnings("unchecked")
    public void onMessage(Message message, byte[] pattern) {
        String taskJson = new String(message.getBody());

        System.out.println("📋 Получена задача: " + (taskJson.length() > 300 ? taskJson.substring(0, 300) + "..." : taskJson));

        try {
            CalculationTask task = objectMapper.readValue(taskJson, CalculationTask.class);

            CalculationRequest request = task.getRequest();
            String userId = task.getUserId();
            String taskId = task.getTaskId();

            System.out.println("   Task ID: " + taskId);
            System.out.println("   User ID: " + userId);

            // 1. Выполняем расчёт ВСЕХ стратегий
            try (Connection conn = clickHouseConfig.getConnection()) {
                orchestratorService.calculate(request, conn);
            }

            // 2. Получаем список всех стратегий из запроса
            Map<String, Object> parameters = request.getParameters();
            Map<String, Object> strategies = (Map<String, Object>) parameters.get("strategies");

            if (strategies == null || strategies.isEmpty()) {
                System.err.println("   ❌ No strategies found in request");
                sendErrorResult(taskId, userId, "No strategies found in request");
                return;
            }

            // 3. Собираем результаты для КАЖДОЙ стратегии
            List<SimulationResult> allResults = new ArrayList<>();

            for (String strategyName : strategies.keySet()) {
                Map<String, Object> strategyConfig = (Map<String, Object>) strategies.get(strategyName);
                Boolean enabled = (Boolean) strategyConfig.get("enabled");

                if (enabled == null || !enabled) {
                    System.out.println("   ⏭️ Strategy '" + strategyName + "' is disabled, skipping");
                    continue;
                }

                System.out.println("   📊 Fetching result for strategy: " + strategyName);

                SimulationResult result = getResultFromCache(request, strategyName, strategyConfig);
                if (result != null) {
                    allResults.add(result);
                    System.out.println("      ✅ Capital: " + result.getFinalCapital() + ", Trades: " + result.getTotalTrades());
                } else {
                    System.out.println("      ⚠️ Result not found for strategy: " + strategyName);
                }
            }

            // 4. Отправляем ВСЕ результаты в одном сообщении
            TaskResult taskResult = new TaskResult();
            taskResult.setTaskId(taskId);
            taskResult.setUserId(userId);
            taskResult.setStatus("COMPLETED");
            taskResult.setResults(allResults);  // ← список результатов
            taskResult.setTimestamp(LocalDateTime.now().toString());

            redisPublisher.publish("results", taskResult);

            System.out.println("✅ Результаты отправлены для taskId: " + taskId);
            System.out.println("   Всего стратегий: " + allResults.size());

        } catch (Exception e) {
            System.err.println("❌ Ошибка обработки задачи: " + e.getMessage());
            e.printStackTrace();
            sendErrorResult(null, null, e.getMessage());
        }
    }

    private SimulationResult getResultFromCache(CalculationRequest request, String strategyName, Map<String, Object> strategyConfig) {
        if (!cacheEnabled || cacheService == null) {
            return null;
        }

        try {
            String cacheKey = buildCacheKey(request, strategyName, strategyConfig);
            SimulationResultCache cached = cacheService.get(cacheKey, SimulationResultCache.class);
            if (cached != null) {
                return cached.toSimulationResult();
            }
        } catch (Exception e) {
            System.err.println("   ❌ Error reading from cache: " + e.getMessage());
        }

        return null;
    }

    @SuppressWarnings("unchecked")
    private String buildCacheKey(CalculationRequest request, String strategyName, Map<String, Object> strategyConfig) {
        java.util.List<String> sortedInstruments = new java.util.ArrayList<>(request.getInstruments());
        java.util.Collections.sort(sortedInstruments);

        Map<String, Object> oscParams = (Map<String, Object>) strategyConfig.get("oscelytor");
        Map<String, Object> trendParams = (Map<String, Object>) strategyConfig.get("trend");
        Map<String, Object> lcParams = (Map<String, Object>) strategyConfig.get("lc");
        Map<String, Object> moneyManagement = (Map<String, Object>) strategyConfig.get("money_management");
        Map<String, Object> entry = (Map<String, Object>) strategyConfig.get("entry");
        Map<String, Object> signalPriority = (Map<String, Object>) strategyConfig.get("signal_priority");
        Map<String, Object> trendFilter = (Map<String, Object>) strategyConfig.get("trend_filter");

        int paramsHash = java.util.Objects.hash(
                oscParams != null ? oscParams.hashCode() : 0,
                trendParams != null ? trendParams.hashCode() : 0,
                lcParams != null ? lcParams.hashCode() : 0,
                moneyManagement != null ? moneyManagement.hashCode() : 0,
                entry != null ? entry.hashCode() : 0,
                signalPriority != null ? signalPriority.hashCode() : 0,
                trendFilter != null ? trendFilter.hashCode() : 0
        );

        return String.format("result:%s:%s:%s:%s:%s:%d",
                request.getUserId(),
                strategyName,
                String.join(",", sortedInstruments),
                request.getFromDate(),
                request.getTillDate(),
                paramsHash);
    }

    private void sendErrorResult(String taskId, String userId, String errorMessage) {
        TaskResult errorResult = new TaskResult();
        errorResult.setTaskId(taskId);
        errorResult.setUserId(userId);
        errorResult.setStatus("ERROR");
        errorResult.setError(errorMessage);
        errorResult.setTimestamp(LocalDateTime.now().toString());
        redisPublisher.publish("results", errorResult);
    }
}