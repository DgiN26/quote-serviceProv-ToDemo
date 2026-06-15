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

            // 2. Получаем список всех стратегий из запроса (новый формат)
            List<StrategyConfig> strategies = request.getStrategies();

            if (strategies == null || strategies.isEmpty()) {
                System.err.println("   ❌ No strategies found in request");
                sendErrorResult(taskId, userId, "No strategies found in request");
                return;
            }

            // 3. Собираем результаты для КАЖДОЙ стратегии
            List<SimulationResult> allResults = new ArrayList<>();

            for (StrategyConfig strategyConfig : strategies) {
                if (!strategyConfig.isEnabled()) {
                    System.out.println("   ⏭️ Strategy '" + strategyConfig.getName() + "' is disabled, skipping");
                    continue;
                }

                System.out.println("   📊 Fetching result for strategy: " + strategyConfig.getName());

                SimulationResult result = getResultFromCache(request, strategyConfig);
                if (result != null) {
                    allResults.add(result);
                    System.out.println("      ✅ Capital: " + result.getFinalCapital() + ", Trades: " + result.getTotalTrades());
                } else {
                    System.out.println("      ⚠️ Result not found for strategy: " + strategyConfig.getName());
                }
            }

            // 4. Отправляем ВСЕ результаты в одном сообщении
            TaskResult taskResult = new TaskResult();
            taskResult.setTaskId(taskId);
            taskResult.setUserId(userId);
            taskResult.setStatus("COMPLETED");
            taskResult.setResults(allResults);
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

    private SimulationResult getResultFromCache(CalculationRequest request, StrategyConfig strategyConfig) {
        if (!cacheEnabled || cacheService == null) {
            return null;
        }

        try {
            // Получаем список символов для этой стратегии
            List<String> strategyInstruments = request.getInstruments().stream()
                    .filter(strategyConfig::shouldProcessSymbol)
                    .collect(java.util.stream.Collectors.toList());

            if (strategyInstruments.isEmpty()) {
                return null;
            }

            String cacheKey = buildCacheKey(request, strategyConfig, strategyInstruments);
            System.out.println("   Looking for cache key: " + cacheKey);

            SimulationResultCache cached = cacheService.get(cacheKey, SimulationResultCache.class);
            if (cached != null) {
                return cached.toSimulationResult();
            }
        } catch (Exception e) {
            System.err.println("   ❌ Error reading from cache: " + e.getMessage());
        }

        return null;
    }

    private String buildCacheKey(CalculationRequest request, StrategyConfig strategyConfig, List<String> instruments) {
        List<String> sortedInstruments = new ArrayList<>(instruments);
        java.util.Collections.sort(sortedInstruments);

        int paramsHash = java.util.Objects.hash(
                strategyConfig.getSettings() != null ? strategyConfig.getSettings().hashCode() : 0,
                strategyConfig.getTrend() != null ? strategyConfig.getTrend().hashCode() : 0,
                strategyConfig.getLc() != null ? strategyConfig.getLc().hashCode() : 0,
                strategyConfig.getMoneyManagement() != null ? strategyConfig.getMoneyManagement().hashCode() : 0,
                strategyConfig.getEntry() != null ? strategyConfig.getEntry().hashCode() : 0,
                strategyConfig.getSignalPriority() != null ? strategyConfig.getSignalPriority().hashCode() : 0,
                strategyConfig.getTrendFilter() != null ? strategyConfig.getTrendFilter().hashCode() : 0
        );

        return String.format("result:%s:%s:%s:%s:%d",
                strategyConfig.getName(),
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