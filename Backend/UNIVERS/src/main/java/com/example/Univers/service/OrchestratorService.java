package com.example.Univers.service;

import com.example.Univers.config.ClickHouseConfig;
import com.example.Univers.logging.Logger;
import com.example.Univers.logick.LC;
import com.example.Univers.logick.Oscelytor;
import com.example.Univers.logick.Trend;
import com.example.Univers.model.CalculationRequest;
import com.example.Univers.model.Signal;
import com.example.Univers.model.SimulationResult;
import com.example.Univers.model.SimulationResultCache;
import com.example.Univers.model.StrategyConfig;
import com.example.Univers.simulation.MEUniversal;
import com.example.Univers.strategy.Strategy;
import com.example.Univers.strategy.StrategyFactory;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.stereotype.Service;

import java.sql.Connection;
import java.time.LocalDateTime;
import java.util.*;

@Service
public class OrchestratorService {

    private final Logger log = Logger.getLogger(OrchestratorService.class);

    @Autowired
    private StrategyFactory strategyFactory;

    @Autowired
    private Oscelytor oscelytor;

    @Autowired
    private Trend trend;

    @Autowired
    private LC lc;

    @Autowired
    private DataLoadService dataLoadService;

    @Autowired
    private MEUniversal meUniversal;

    @Autowired
    private ClickHouseConfig clickHouseConfig;

    @Autowired(required = false)
    private CacheService cacheService;

    public void calculate(CalculationRequest request) {
        LocalDateTime startTime = LocalDateTime.now();
        String userId = request.getUserId();

        log.header("РАСЧЁТ ДЛЯ ПОЛЬЗОВАТЕЛЯ: " + userId);
        log.info("💰 Капитал: {}", request.getTotalCapital());
        log.info("📊 Режим: {}", request.getCapitalMode());
        log.info("📊 Стратегий: {}", request.getStrategies().size());
        log.info("📅 Период: {} - {}", request.getFromDate(), request.getTillDate());

        try (Connection conn = clickHouseConfig.getConnection()) {

            // 1. Загружаем данные ОДИН РАЗ для всех стратегий (глобальный список)
            Map<String, DataLoadService.DailyHistory> allData = dataLoadService.loadDailyCandles(
                    conn,
                    request.getInstruments(),
                    request.getFromDate(),
                    request.getTillDate()
            );

            log.info("📥 Загружено символов: {}", allData.size());

            // 2. Агрегированная мапка для всех стратегий
            Map<String, Map<String, Map<String, Signal>>> aggregatedSignals = new LinkedHashMap<>();

            // 3. Собираем конфиги для MEUniversal
            List<Map<String, Object>> strategyConfigsForME = new ArrayList<>();

            // 4. Промежуточные результаты для ME
            Map<String, Map<String, Map<String, Object>>> oscAllResults = new LinkedHashMap<>();
            Map<String, Map<String, String>> trendAllResults = new LinkedHashMap<>();
            Map<String, Map<String, Map<String, Signal>>> lcAllResults = new LinkedHashMap<>();

            // 5. Обрабатываем каждую стратегию
            for (StrategyConfig config : request.getStrategies()) {
                if (!config.isEnabled()) {
                    log.info("   ⏭️ Стратегия '{}' отключена", config.getName());
                    continue;
                }

                String strategyName = config.getName();
                log.info("🔄 Обработка стратегии: {}", strategyName);

                try {
                    Strategy strategy = strategyFactory.getStrategy(strategyName);

                    // ===== ФИЛЬТРАЦИЯ ИНСТРУМЕНТОВ ДЛЯ СТРАТЕГИИ =====
                    List<String> strategyInstruments;
                    if (config.getInstruments() != null && config.getInstruments().contains("ALL")) {
                        strategyInstruments = request.getInstruments();
                    } else if (config.getInstruments() != null && !config.getInstruments().isEmpty()) {
                        strategyInstruments = config.getInstruments();
                    } else {
                        strategyInstruments = request.getInstruments();
                    }

                    // Фильтруем данные для этой стратегии
                    Map<String, DataLoadService.DailyHistory> filteredData = new LinkedHashMap<>();
                    for (String symbol : strategyInstruments) {
                        if (allData.containsKey(symbol)) {
                            filteredData.put(symbol, allData.get(symbol));
                        }
                    }

                    if (filteredData.isEmpty()) {
                        log.info("   ⚠️ Нет данных для стратегии '{}' (символы: {})", strategyName, strategyInstruments);
                        continue;
                    }

                    log.info("   📊 Символов для стратегии '{}': {}", strategyName, filteredData.size());

                    // ===== 5a. OSCELYTOR =====
                    Map<String, Object> oscParams = new HashMap<>(config.getOscelytor() != null ?
                            config.getOscelytor() : Collections.emptyMap());
                    oscParams.put("instruments", strategyInstruments);
                    oscParams.put("fromDate", request.getFromDate());
                    oscParams.put("toDate", request.getTillDate());

                    Map<String, Map<String, Map<String, Object>>> oscResult =
                            oscelytor.calculate(
                                    filteredData,
                                    strategy,
                                    oscParams,
                                    conn,
                                    request.getFromDate(),
                                    request.getTillDate()
                            );

                    log.info("   ✅ Oscelytor: {} символов", oscResult.size());
                    oscAllResults.putAll(oscResult);

                    // ===== 5b. TREND =====
                    Map<String, Object> trendParams = new HashMap<>(config.getTrend() != null ?
                            config.getTrend() : Collections.emptyMap());
                    trendParams.put("instruments", strategyInstruments);
                    trendParams.put("fromDate", request.getFromDate());
                    trendParams.put("toDate", request.getTillDate());

                    Map<String, Map<String, String>> trendResult =
                            trend.calculate(
                                    filteredData,
                                    strategy,
                                    trendParams,
                                    conn,
                                    request.getFromDate(),
                                    request.getTillDate()
                            );

                    log.info("   ✅ Trend: {} символов", trendResult.size());
                    trendAllResults.putAll(trendResult);

                    // ===== 5c. LC (дивергенции + комбинирование) =====
                    Map<String, Object> lcParams = new HashMap<>(config.getLc() != null ?
                            config.getLc() : Collections.emptyMap());
                    lcParams.put("instruments", strategyInstruments);
                    lcParams.put("fromDate", request.getFromDate());
                    lcParams.put("toDate", request.getTillDate());

                    Map<String, Map<String, Map<String, Signal>>> lcResult =
                            lc.calculate(
                                    filteredData,
                                    strategy,
                                    oscResult,
                                    trendResult,
                                    lcParams,
                                    strategyName
                            );

                    log.info("   ✅ LC: {} символов", lcResult.size());
                    lcAllResults.putAll(lcResult);

                    // 5d. Агрегируем сигналы в общую мапку
                    for (Map.Entry<String, Map<String, Map<String, Signal>>> symbolEntry : lcResult.entrySet()) {
                        String symbol = symbolEntry.getKey();
                        Map<String, Map<String, Signal>> dateMap = symbolEntry.getValue();

                        for (Map.Entry<String, Map<String, Signal>> dateEntry : dateMap.entrySet()) {
                            String date = dateEntry.getKey();
                            Map<String, Signal> strategySignalMap = dateEntry.getValue();

                            aggregatedSignals
                                    .computeIfAbsent(symbol, k -> new LinkedHashMap<>())
                                    .computeIfAbsent(date, k -> new LinkedHashMap<>())
                                    .putAll(strategySignalMap);
                        }
                    }

                    // 5e. Сохраняем конфиг стратегии для MEUniversal
                    Map<String, Object> strategyConfigForME = new HashMap<>();
                    strategyConfigForME.put("name", strategyName);
                    strategyConfigForME.put("allocation", config.getAllocation() != null ? config.getAllocation() : 0.0);
                    strategyConfigForME.put("money_management", config.getMoneyManagement() != null ? config.getMoneyManagement() : Collections.emptyMap());
                    strategyConfigForME.put("entry", config.getEntry() != null ? config.getEntry() : Collections.emptyMap());
                    strategyConfigForME.put("signal_priority", config.getSignalPriority() != null ? config.getSignalPriority() : Collections.emptyMap());
                    strategyConfigForME.put("trend_filter", config.getTrendFilter() != null ? config.getTrendFilter() : Collections.emptyMap());
                    strategyConfigForME.put("initial_capital", config.getStrategyCapital(request.getTotalCapital()));

                    strategyConfigsForME.add(strategyConfigForME);

                } catch (Exception e) {
                    log.error("   ❌ Ошибка в стратегии '{}': {}", strategyName, e.getMessage(), e);
                }
            }

            // 6. Проверяем, есть ли сигналы
            if (aggregatedSignals.isEmpty()) {
                log.warning("⚠️ Нет сигналов ни от одной стратегии!");
                return;
            }

            log.info("📊 Агрегировано сигналов: {} символов", aggregatedSignals.size());

            // 7. Загружаем минутные данные (по всем сигналам)
            Map<String, List<Signal>> signalsForMinutes = convertAggregatedToSignals(aggregatedSignals);
            Map<String, List<MEUniversal.MinuteCandle>> minuteData =
                    dataLoadService.loadMinuteCandlesForSignals(
                            conn,
                            signalsForMinutes,
                            request.getFromDate(),
                            request.getTillDate()
                    );

            log.info("📥 Загружено минутных свечей: {}",
                    minuteData.values().stream().mapToInt(List::size).sum());

            // 8. MEUniversal — ОДНА ПРОХОДКА для всех стратегий с приоритетами и трендами
            SimulationResult result = meUniversal.simulateFromData(
                    minuteData,
                    aggregatedSignals,
                    oscAllResults,
                    trendAllResults,
                    lcAllResults,
                    strategyConfigsForME,
                    userId,
                    conn,
                    request.getFromDate(),
                    request.getTillDate()
            );

            log.info("✅ Симуляция завершена. Капитал: {}, Сделок: {}",
                    result.getFinalCapital(), result.getTotalTrades());

        } catch (Exception e) {
            log.error("❌ Критическая ошибка: {}", e.getMessage(), e);
        }

        log.finish("РАСЧЁТ ЗАВЕРШЁН", startTime);
    }

    // ===================================================================
    // ВСПОМОГАТЕЛЬНЫЕ МЕТОДЫ
    // ===================================================================

    private Map<String, List<Signal>> convertAggregatedToSignals(
            Map<String, Map<String, Map<String, Signal>>> aggregatedSignals) {

        Map<String, List<Signal>> signals = new HashMap<>();

        for (Map.Entry<String, Map<String, Map<String, Signal>>> symbolEntry : aggregatedSignals.entrySet()) {
            String symbol = symbolEntry.getKey();
            List<Signal> signalList = new ArrayList<>();

            for (Map.Entry<String, Map<String, Signal>> dateEntry : symbolEntry.getValue().entrySet()) {
                String date = dateEntry.getKey();
                for (Signal signal : dateEntry.getValue().values()) {
                    Signal copy = new Signal();
                    copy.setSymbol(symbol);
                    copy.setDate(date);
                    copy.setSignalType(signal.getSignalType());
                    copy.setStrength(signal.getStrength());
                    signalList.add(copy);
                }
            }

            if (!signalList.isEmpty()) {
                signals.put(symbol, signalList);
            }
        }

        return signals;
    }

    private String buildResultCacheKey(String strategyName, CalculationRequest request, StrategyConfig config) {
        List<String> sortedInstruments = new ArrayList<>(request.getInstruments());
        Collections.sort(sortedInstruments);

        int paramsHash = Objects.hash(
                config.getOscelytor() != null ? config.getOscelytor().hashCode() : 0,
                config.getTrend() != null ? config.getTrend().hashCode() : 0,
                config.getLc() != null ? config.getLc().hashCode() : 0,
                config.getMoneyManagement() != null ? config.getMoneyManagement().hashCode() : 0,
                config.getEntry() != null ? config.getEntry().hashCode() : 0,
                config.getSignalPriority() != null ? config.getSignalPriority().hashCode() : 0,
                config.getTrendFilter() != null ? config.getTrendFilter().hashCode() : 0
        );

        return String.format("result:%s:%s:%s:%s:%d",
                strategyName,
                String.join(",", sortedInstruments),
                request.getFromDate(),
                request.getTillDate(),
                paramsHash);
    }
}