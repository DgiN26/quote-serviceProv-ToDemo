package com.example.Univers.service;

import com.example.Univers.logging.Logger;
import com.example.Univers.model.CalculationRequest;
import com.example.Univers.model.Signal;
import com.example.Univers.model.SimulationResult;
import com.example.Univers.model.SimulationResultCache;
import com.example.Univers.model.StrategyConfig;
import com.example.Univers.simulation.MEUniversal;
import jakarta.annotation.PreDestroy;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.stereotype.Service;

import java.math.BigDecimal;
import java.sql.Connection;
import java.sql.SQLException;
import java.time.LocalDateTime;
import java.util.*;
import java.util.stream.Collectors;

@Service
public class OrchestratorService {

    private final Logger log = Logger.getLogger(OrchestratorService.class);
    private final SignalService signalService;
    private final DataLoadService dataLoadService;
    private final MEUniversal meUniversal;

    @Autowired(required = false)
    private CacheService cacheService;

    @Value("${redis.cache.enabled:true}")
    private boolean cacheEnabled;

    @Value("${redis.cache.ttl.results:86400}")
    private long resultsTtl;

    public OrchestratorService(SignalService signalService, DataLoadService dataLoadService) {
        this.signalService = signalService;
        this.dataLoadService = dataLoadService;
        this.meUniversal = new MEUniversal(dataLoadService);
    }

    public void calculate(CalculationRequest request, Connection conn) {
        LocalDateTime startTime = LocalDateTime.now();
        String userId = request.getUserId();
        List<String> globalInstruments = request.getInstruments();
        List<StrategyConfig> strategies = request.getStrategies();

        log.header("РАСЧЁТ ДЛЯ ПОЛЬЗОВАТЕЛЯ: " + userId);
        log.info("💰 Общий капитал: {}", request.getTotalCapital());
        log.info("📊 Режим капитала: {}", request.getCapitalMode());
        log.info("📊 Инструментов: {}", globalInstruments.size());
        log.info("📅 Период: {} - {}", request.getFromDate(), request.getTillDate());

        if (strategies == null || strategies.isEmpty()) {
            log.warning("Нет стратегий для расчёта!");
            return;
        }

        int processedCount = 0;

        if (request.isAllocationMode()) {
            // Режим распределения: разные капиталы для каждой стратегии
            log.info("📊 Режим ALLOCATION - капитал распределяется между стратегиями");

            // Проверяем сумму allocation
            double totalAllocation = strategies.stream()
                    .filter(StrategyConfig::isEnabled)
                    .mapToDouble(s -> s.getAllocation() != null ? s.getAllocation() : 0)
                    .sum();

            if (Math.abs(totalAllocation - 1.0) > 0.01) {
                log.warning("⚠️ Сумма allocation ({}) != 1.0, результаты могут быть некорректны", totalAllocation);
            }

            for (StrategyConfig strategyConfig : strategies) {
                if (!strategyConfig.isEnabled()) {
                    log.info("   ⏭️ Стратегия '{}' отключена", strategyConfig.getName());
                    continue;
                }

                processedCount++;
                log.info("   🔄 Обработка стратегии: {} [{}/{}]", strategyConfig.getName(), processedCount, strategies.size());
                log.info("      📊 Выделено капитала: {} ({}%)",
                        strategyConfig.getStrategyCapital(request.getTotalCapital()),
                        strategyConfig.getAllocation() * 100);

                try {
                    processStrategy(request, conn, userId, globalInstruments, strategyConfig);
                } catch (Exception e) {
                    log.error("      ❌ Ошибка при обработке стратегии '{}': {}", strategyConfig.getName(), e.getMessage(), e);
                }
            }
        } else {
            // Режим общего портфеля: один капитал для всех стратегий
            log.info("📊 Режим SHARED - общий капитал для всех стратегий");

            for (StrategyConfig strategyConfig : strategies) {
                if (!strategyConfig.isEnabled()) {
                    log.info("   ⏭️ Стратегия '{}' отключена", strategyConfig.getName());
                    continue;
                }

                processedCount++;
                log.info("   🔄 Обработка стратегии: {} [{}/{}]", strategyConfig.getName(), processedCount, strategies.size());

                try {
                    processStrategyWithSharedCapital(request, conn, userId, globalInstruments, strategyConfig);
                } catch (Exception e) {
                    log.error("      ❌ Ошибка при обработке стратегии '{}': {}", strategyConfig.getName(), e.getMessage(), e);
                }
            }
        }

        log.finish("РАСЧЁТ ЗАВЕРШЁН", startTime);
    }

    /**
     * Обработка стратегии с выделенным капиталом (режим allocation)
     */
    private void processStrategy(CalculationRequest request, Connection conn, String userId,
                                 List<String> globalInstruments, StrategyConfig strategyConfig) throws Exception {

        // Получаем список символов для этой стратегии
        List<String> strategyInstruments = globalInstruments.stream()
                .filter(strategyConfig::shouldProcessSymbol)
                .collect(Collectors.toList());

        if (strategyInstruments.isEmpty()) {
            log.info("      ⏭️ Нет символов для стратегии {}", strategyConfig.getName());
            return;
        }

        String resultCacheKey = buildResultCacheKey(
                strategyConfig.getName(),
                strategyInstruments,
                request.getFromDate(),
                request.getTillDate(),
                strategyConfig
        );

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
            }
            log.info("      📦 Cache MISS - выполняем симуляцию");
        }

        // Получаем капитал для этой стратегии
        BigDecimal strategyCapital = strategyConfig.getStrategyCapital(request.getTotalCapital());

        // Строим конфиг для MEUniversal
        Map<String, Object> meConfig = buildMeConfig(strategyConfig);
        meConfig.put("initial_capital", strategyCapital);

        log.info("      🔍 Получение сигналов для стратегии '{}'...", strategyConfig.getName());

        Map<String, List<Signal>> signals = signalService.getSignals(
                conn,
                strategyConfig.getName(),
                strategyConfig.getSettings(),
                strategyConfig.getTrend(),
                strategyConfig.getLc(),
                strategyInstruments,
                request.getFromDate(),
                request.getTillDate()
        );

        log.info("      📊 Получено сигналов: {}", signals.values().stream().mapToInt(List::size).sum());

        if (signals.isEmpty()) {
            log.info("      ⚠️ Нет сигналов для стратегии {}", strategyConfig.getName());
            return;
        }

        log.info("      🔄 Преобразование сигналов в Map...");
        Map<String, Map<String, Signal>> signalMap = toSignalMap(signals);

        // Загружаем минутные данные только если нужно
        Map<String, List<MEUniversal.MinuteCandle>> minuteData;
        if (needMinuteData(meConfig, strategyConfig.getName())) {
            log.info("      📥 Загрузка минутных данных...");
            minuteData = dataLoadService.loadMinuteCandlesForSignals(
                    conn, signals, request.getFromDate(), request.getTillDate()
            );
            log.info("      📊 Загружено минутных свечей: {}",
                    minuteData.values().stream().mapToInt(List::size).sum());
        } else {
            log.info("      ⚡ Минутные данные не требуются");
            minuteData = Collections.emptyMap();
        }

        log.info("      🚀 Запуск симуляции...");
        SimulationResult result = meUniversal.simulateFromData(
                minuteData, signalMap, strategyConfig.getName(), meConfig, userId, conn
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

    /**
     * Обработка стратегии с общим капиталом (режим shared)
     */
    private void processStrategyWithSharedCapital(CalculationRequest request, Connection conn, String userId,
                                                  List<String> globalInstruments, StrategyConfig strategyConfig) throws Exception {

        List<String> strategyInstruments = globalInstruments.stream()
                .filter(strategyConfig::shouldProcessSymbol)
                .collect(Collectors.toList());

        if (strategyInstruments.isEmpty()) {
            log.info("      ⏭️ Нет символов для стратегии {}", strategyConfig.getName());
            return;
        }

        Map<String, Object> meConfig = buildMeConfig(strategyConfig);
        BigDecimal strategyCapital = strategyConfig.getStrategyCapital(request.getTotalCapital());
        meConfig.put("initial_capital", strategyCapital);
        meConfig.put("shared_capital", true);

        log.info("      🔍 Получение сигналов для стратегии '{}'...", strategyConfig.getName());

        Map<String, List<Signal>> signals = signalService.getSignals(
                conn,
                strategyConfig.getName(),
                strategyConfig.getSettings(),
                strategyConfig.getTrend(),
                strategyConfig.getLc(),
                strategyInstruments,
                request.getFromDate(),
                request.getTillDate()
        );

        log.info("      📊 Получено сигналов: {}", signals.values().stream().mapToInt(List::size).sum());

        if (signals.isEmpty()) {
            log.info("      ⚠️ Нет сигналов для стратегии {}", strategyConfig.getName());
            return;
        }

        log.info("      🔄 Преобразование сигналов в Map...");
        Map<String, Map<String, Signal>> signalMap = toSignalMap(signals);

        Map<String, List<MEUniversal.MinuteCandle>> minuteData;
        if (needMinuteData(meConfig, strategyConfig.getName())) {
            log.info("      📥 Загрузка минутных данных...");
            minuteData = dataLoadService.loadMinuteCandlesForSignals(
                    conn, signals, request.getFromDate(), request.getTillDate()
            );
        } else {
            log.info("      ⚡ Минутные данные не требуются");
            minuteData = Collections.emptyMap();
        }

        log.info("      🚀 Запуск симуляции...");
        SimulationResult result = meUniversal.simulateFromData(
                minuteData, signalMap, strategyConfig.getName(), meConfig, userId, conn
        );

        log.info("      ✅ Симуляция завершена");
    }

    private boolean needMinuteData(Map<String, Object> meConfig, String strategyName) {
        List<String> dailyStrategies = Arrays.asList(
                "ma", "ma_cross", "adx", "ichimoku", "elliott", "turtle", "keltner"
        );

        if (dailyStrategies.contains(strategyName.toLowerCase())) {
            return false;
        }

        Map<String, Object> entry = (Map<String, Object>) meConfig.get("entry");
        if (entry != null) {
            boolean entryAtFirstMinute = (boolean) entry.getOrDefault("entry_at_first_minute", true);
            if (!entryAtFirstMinute) {
                return true;
            }
        }

        return false;
    }

    private Map<String, Object> buildMeConfig(StrategyConfig strategyConfig) {
        Map<String, Object> meConfig = new HashMap<>();
        meConfig.put("enabled", true);
        meConfig.put("money_management", strategyConfig.getMoneyManagement());
        meConfig.put("entry", strategyConfig.getEntry());
        meConfig.put("signal_priority", strategyConfig.getSignalPriority());
        meConfig.put("trend_filter", strategyConfig.getTrendFilter());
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

    private String buildResultCacheKey(String strategyName, List<String> instruments,
                                       String fromDate, String toDate, StrategyConfig strategyConfig) {

        List<String> sortedInstruments = new ArrayList<>(instruments);
        Collections.sort(sortedInstruments);

        int paramsHash = Objects.hash(
                strategyConfig.getSettings() != null ? strategyConfig.getSettings().hashCode() : 0,
                strategyConfig.getTrend() != null ? strategyConfig.getTrend().hashCode() : 0,
                strategyConfig.getLc() != null ? strategyConfig.getLc().hashCode() : 0,
                strategyConfig.getMoneyManagement() != null ? strategyConfig.getMoneyManagement().hashCode() : 0,
                strategyConfig.getEntry() != null ? strategyConfig.getEntry().hashCode() : 0,
                strategyConfig.getSignalPriority() != null ? strategyConfig.getSignalPriority().hashCode() : 0,
                strategyConfig.getTrendFilter() != null ? strategyConfig.getTrendFilter().hashCode() : 0
        );

        return String.format("result:%s:%s:%s:%s:%d",
                strategyName,
                String.join(",", sortedInstruments),
                fromDate, toDate,
                paramsHash);
    }

    @PreDestroy
    public void cleanup() {
        log.info("🧹 OrchestratorService shutdown");
    }
}