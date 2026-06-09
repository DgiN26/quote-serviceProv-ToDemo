package com.example.Univers.service;

import com.example.Univers.logging.Logger;
import com.example.Univers.model.CalculationRequest;
import com.example.Univers.model.Signal;
import com.example.Univers.model.SimulationResult;
import com.example.Univers.model.SimulationResultCache;
import com.example.Univers.simulation.MEUniversal;
import jakarta.annotation.PreDestroy;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.stereotype.Service;
import java.sql.Connection;
import java.sql.SQLException;
import java.time.LocalDateTime;
import com.example.Univers.logging.Logger;
import java.util.*;

@Service
public class OrchestratorService {

    private final Logger log = Logger.getLogger(OrchestratorService.class);
    private final SignalService signalService;
    private final DataLoadService dataLoadService;
    private final MEUniversal meUniversal;

    // ========== ДОБАВЛЕННЫЕ ПОЛЯ ==========
    @Autowired(required = false)
    private CacheService cacheService;

    @Value("${redis.cache.enabled:true}")
    private boolean cacheEnabled;

    @Value("${redis.cache.ttl.results:86400}")
    private long resultsTtl;
    // ====================================

    public OrchestratorService(SignalService signalService, DataLoadService dataLoadService) {
        this.signalService = signalService;
        this.dataLoadService = dataLoadService;
        this.meUniversal = new MEUniversal();
    }

    public void calculate(CalculationRequest request, Connection conn) {
        LocalDateTime startTime = LocalDateTime.now();
        String userId = request.getUserId();
        List<String> instruments = request.getInstruments();

        log.header("РАСЧЁТ ДЛЯ ПОЛЬЗОВАТЕЛЯ: " + userId);
        log.info("📊 Инструментов: {}", instruments.size());
        log.info("📅 Период: {} - {}", request.getFromDate(), request.getTillDate());

        Map<String, Object> strategies = (Map<String, Object>) request.getParameters().get("strategies");

        if (strategies == null || strategies.isEmpty()) {
            log.warning("Нет стратегий для расчёта!");
            return;
        }

        int processedCount = 0;
        for (Map.Entry<String, Object> entry : strategies.entrySet()) {
            String strategyName = entry.getKey();
            Map<String, Object> strategyConfig = (Map<String, Object>) entry.getValue();

            if (!(boolean) strategyConfig.getOrDefault("enabled", false)) {
                log.info("   ⏭️ Стратегия '{}' отключена", strategyName);
                continue;
            }

            processedCount++;
            log.info("   🔄 Обработка стратегии: {} [{}/{}]", strategyName, processedCount, strategies.size());

            try {
                processStrategy(request, conn, userId, instruments, strategyName, strategyConfig);
            } catch (Exception e) {
                log.error("      ❌ Ошибка при обработке стратегии '{}': {}", strategyName, e.getMessage(), e);
                // Продолжаем со следующей стратегией
            }
        }

        log.finish("РАСЧЁТ ЗАВЕРШЁН", startTime);
    }

    private void processStrategy(CalculationRequest request, Connection conn, String userId,
                                 List<String> instruments, String strategyName,
                                 Map<String, Object> strategyConfig) throws Exception {

        String resultCacheKey = buildResultCacheKey(userId, strategyName, instruments,
                request.getFromDate(), request.getTillDate(), strategyConfig);

        if (cacheEnabled && cacheService != null) {
            try {
                SimulationResultCache cacheEntry = cacheService.get(resultCacheKey, SimulationResultCache.class);
                if (cacheEntry != null) {
                    log.info("      📦 Cache HIT! Результат из кеша");
                    log.info("      📊 Капитал: {} | Сделок: {} | LONG: {} | SHORT: {}",
                            cacheEntry.getFinalCapital(),
                            cacheEntry.getTotalTrades(),
                            cacheEntry.getLongTrades(),
                            cacheEntry.getShortTrades());
                    return;
                }
            } catch (Exception e) {
                log.warning("      ⚠️ Ошибка чтения кеша: {}", e.getMessage());
                // Если ошибка кеша - игнорируем и идём дальше
            }
            log.info("      📦 Cache MISS - выполняем симуляцию");
        }

        Map<String, Object> oscParams = (Map<String, Object>) strategyConfig.get("oscelytor");
        Map<String, Object> trendParams = (Map<String, Object>) strategyConfig.get("trend");
        Map<String, Object> lcParams = (Map<String, Object>) strategyConfig.get("lc");
        Map<String, Object> meConfig = buildMeConfig(strategyConfig);

        if (!(boolean) meConfig.getOrDefault("enabled", false)) {
            log.info("      ⏭️ ME отключена");
            return;
        }

        log.info("      🔍 Получение сигналов для стратегии '{}'...", strategyName);
        Map<String, List<Signal>> signals = signalService.getSignals(
                conn, strategyName, oscParams, trendParams, lcParams,
                instruments, request.getFromDate(), request.getTillDate()
        );

        log.info("      📊 Получено сигналов: {}", signals.values().stream().mapToInt(List::size).sum());

        if (signals.isEmpty()) {
            log.info("      ⚠️ Нет сигналов для стратегии {}", strategyName);
            return;
        }

        log.info("      🔄 Преобразование сигналов в Map...");
        Map<String, Map<String, Signal>> signalMap = toSignalMap(signals);

        log.info("      📥 Загрузка минутных данных...");
        Map<String, List<MEUniversal.MinuteCandle>> minuteData = dataLoadService.loadMinuteCandlesForSignals(
                conn, signals, request.getFromDate(), request.getTillDate()
        );

        log.info("      📊 Загружено минутных свечей: {}",
                minuteData.values().stream().mapToInt(List::size).sum());

        log.info("      🚀 Запуск симуляции...");
        SimulationResult result = meUniversal.simulateFromData(
                minuteData, signalMap, strategyName, meConfig, userId
        );

        if (cacheEnabled && cacheService != null && result != null) {
            try {
                SimulationResultCache cacheEntry = new SimulationResultCache(result);
                cacheService.put(resultCacheKey, cacheEntry, resultsTtl);
                log.info("      📦 Результат сохранён в кеш");
            } catch (Exception e) {
                log.warning("      ⚠️ Ошибка сохранения в кеш: {}", e.getMessage());
            }
        }

        log.info("      ✅ Симуляция завершена");
    }

    private Map<String, Object> buildMeConfig(Map<String, Object> strategyConfig) {
        Map<String, Object> meConfig = (Map<String, Object>) strategyConfig.get("me");
        if (meConfig == null) {
            meConfig = new HashMap<>();
            meConfig.put("enabled", true);
            meConfig.put("money_management", strategyConfig.get("money_management"));
            meConfig.put("entry", strategyConfig.get("entry"));
            meConfig.put("signal_priority", strategyConfig.get("signal_priority"));
            meConfig.put("trend_filter", strategyConfig.get("trend_filter"));
        }
        return meConfig;
    }

    private Map<String, Map<String, Signal>> toSignalMap(Map<String, List<Signal>> signals) {
        Map<String, Map<String, Signal>> signalMap = new HashMap<>();
        for (Map.Entry<String, List<Signal>> entry : signals.entrySet()) {
            Map<String, Signal> dayMap = new HashMap<>();
            for (Signal s : entry.getValue()) {
                dayMap.put(s.getDate(), s);
            }
            signalMap.put(entry.getKey(), dayMap);
        }
        return signalMap;
    }

    // ========== ДОБАВЛЕННЫЙ МЕТОД ==========
    private String buildResultCacheKey(String userId, String strategyName, List<String> instruments,
                                       String fromDate, String toDate, Map<String, Object> strategyConfig) {

        // Сортируем инструменты для одинакового ключа
        List<String> sortedInstruments = new ArrayList<>(instruments);
        Collections.sort(sortedInstruments);

        // Извлекаем параметры стратегии
        Map<String, Object> oscParams = (Map<String, Object>) strategyConfig.get("oscelytor");
        Map<String, Object> trendParams = (Map<String, Object>) strategyConfig.get("trend");
        Map<String, Object> lcParams = (Map<String, Object>) strategyConfig.get("lc");
        Map<String, Object> moneyManagement = (Map<String, Object>) strategyConfig.get("money_management");
        Map<String, Object> entry = (Map<String, Object>) strategyConfig.get("entry");
        Map<String, Object> signalPriority = (Map<String, Object>) strategyConfig.get("signal_priority");
        Map<String, Object> trendFilter = (Map<String, Object>) strategyConfig.get("trend_filter");

        // Создаём хеш от всех параметров
        int paramsHash = Objects.hash(
                oscParams != null ? oscParams.hashCode() : 0,
                trendParams != null ? trendParams.hashCode() : 0,
                lcParams != null ? lcParams.hashCode() : 0,
                moneyManagement != null ? moneyManagement.hashCode() : 0,
                entry != null ? entry.hashCode() : 0,
                signalPriority != null ? signalPriority.hashCode() : 0,
                trendFilter != null ? trendFilter.hashCode() : 0
        );

        return String.format("result:%s:%s:%s:%s:%s:%d",
                userId, strategyName,
                String.join(",", sortedInstruments),
                fromDate, toDate,
                paramsHash);
    }

    public SimulationResult calculateAndReturn(CalculationRequest request, Connection conn,
                                               String strategyName, Map<String, Object> strategyConfig) throws SQLException {
        // Выполняем расчёт
        calculate(request, conn);

        // Забираем результат из кеша
        String resultKey = buildResultCacheKey(
                request.getUserId(),
                strategyName,
                request.getInstruments(),
                request.getFromDate(),
                request.getTillDate(),
                strategyConfig
        );

        if (cacheEnabled && cacheService != null) {
            SimulationResultCache cacheEntry = cacheService.get(resultKey, SimulationResultCache.class);
            if (cacheEntry != null) {
                return cacheEntry.toSimulationResult();
            }
        }

        return null;
    }

    @PreDestroy
    public void cleanup() {
        log.info("🧹 OrchestratorService shutdown - no active simulations");
        // Если есть флаг активной симуляции, можно его сбросить
    }
    // ======================================
}