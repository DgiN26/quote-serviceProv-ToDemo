package com.example.Univers.simulation;

import com.example.Univers.model.Signal;
import com.example.Univers.model.SimulationResult;
import com.example.Univers.service.DataLoadService;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.datatype.jsr310.JavaTimeModule;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.stereotype.Component;

import java.io.File;
import java.io.FileWriter;
import java.io.PrintWriter;
import java.math.BigDecimal;
import java.math.RoundingMode;
import java.sql.Connection;
import java.time.Duration;
import java.time.LocalDateTime;
import java.time.ZoneId;
import java.time.format.DateTimeFormatter;
import java.util.*;
import java.util.concurrent.atomic.AtomicLong;
import java.util.concurrent.locks.ReentrantReadWriteLock;

@Component
public class MEUniversal {

    private volatile boolean shutdownRequested = false;

    public void requestShutdown() {
        this.shutdownRequested = true;
        System.out.println("🛑 MEUniversal: shutdown requested");
    }

    private final ObjectMapper objectMapper = new ObjectMapper()
            .registerModule(new JavaTimeModule());

    private static final DateTimeFormatter DAY_FORMATTER = DateTimeFormatter.ofPattern("yyyy-MM-dd");
    private static final DateTimeFormatter TRADE_TIME_FORMATTER = DateTimeFormatter.ofPattern("yyyy-MM-dd HH:mm");

    // ========== НАСТРОЙКИ СИМУЛЯЦИИ ==========
    private static final double SLIPPAGE_PERCENT = 0.001; // 0.1%

    // ========== ГЛОБАЛЬНЫЙ КАПИТАЛ ==========
    private BigDecimal totalCapital;
    private BigDecimal maxCapital;
    private BigDecimal initialTotalCapital;

    // ========== КОНФИГУРАЦИИ СТРАТЕГИЙ (КЕШ) ==========
    private Map<String, StrategyConfig> strategyConfigs;

    // ========== СОСТОЯНИЕ СТРАТЕГИЙ ==========
    private final Map<String, BigDecimal> strategyFreeCapital = new HashMap<>();
    private final Map<String, Integer> strategyOpenPositionsCount = new HashMap<>();

    // ========== ПОЗИЦИИ ==========
    private final Map<String, Position> openPositions = new HashMap<>();
    private final Map<String, Double> lastPrices = new HashMap<>();

    // ========== СТАТИСТИКА ==========
    private final List<Trade> trades = new ArrayList<>();
    private final ReentrantReadWriteLock capitalLock = new ReentrantReadWriteLock();

    private final AtomicLong longSignals = new AtomicLong(0);
    private final AtomicLong shortSignals = new AtomicLong(0);
    private final AtomicLong stopLossExecuted = new AtomicLong(0);

    private final Object logLock = new Object();

    private String tradeLogPath;
    private String otchetLogPath;
    private PrintWriter otchetLogWriter;
    private final AtomicLong otchetSeq = new AtomicLong(0);

    private BigDecimal dayStartCapital = BigDecimal.ZERO;
    private String currentMarketDay = null;
    private final Object dayTrackingLock = new Object();
    private long lastProcessedTimestamp = 0;

    // ========== DataLoadService ==========
    private final DataLoadService dataLoadService;

    @Autowired
    public MEUniversal(DataLoadService dataLoadService) {
        this.dataLoadService = dataLoadService;
    }

    // ===================================================================
    // ОПТИМИЗИРОВАННЫЙ КЛАСС СВЕЧИ
    // ===================================================================

    public static class MinuteCandle {
        public final String symbol;
        public final double open;
        public final double high;
        public final double low;
        public final double close;
        public final long timestamp;

        public MinuteCandle(String symbol, double open, double high, double low, double close, long timestamp) {
            this.symbol = symbol;
            this.open = open;
            this.high = high;
            this.low = low;
            this.close = close;
            this.timestamp = timestamp;
        }

        public MinuteCandle(String symbol, double open, double high, double low, double close, LocalDateTime time) {
            this(symbol, open, high, low, close, time.atZone(ZoneId.systemDefault()).toInstant().toEpochMilli());
        }

        public LocalDateTime toLocalDateTime() {
            return LocalDateTime.ofInstant(
                    java.time.Instant.ofEpochMilli(timestamp),
                    ZoneId.systemDefault()
            );
        }
    }

    // ===================================================================
    // ВСПОМОГАТЕЛЬНЫЕ МЕТОДЫ
    // ===================================================================

    private LocalDateTime toLocalDateTime(long timestamp) {
        return LocalDateTime.ofInstant(
                java.time.Instant.ofEpochMilli(timestamp),
                ZoneId.systemDefault()
        );
    }

    private long toTimestamp(LocalDateTime time) {
        return time.atZone(ZoneId.systemDefault()).toInstant().toEpochMilli();
    }

    private BigDecimal calculateCommission(BigDecimal amount, boolean applyCommission) {
        if (!applyCommission) return BigDecimal.ZERO;
        return amount.multiply(new BigDecimal("0.0005")).setScale(2, RoundingMode.HALF_UP);
    }

    private void updateTotalCapital(BigDecimal delta) {
        capitalLock.writeLock().lock();
        try {
            totalCapital = totalCapital.add(delta);
            if (totalCapital.compareTo(maxCapital) > 0) {
                maxCapital = totalCapital;
            }
        } finally {
            capitalLock.writeLock().unlock();
        }
    }

    private BigDecimal getTotalCapital() {
        capitalLock.readLock().lock();
        try {
            return totalCapital;
        } finally {
            capitalLock.readLock().unlock();
        }
    }

    private void resetState() {
        openPositions.clear();
        lastPrices.clear();
        trades.clear();
        longSignals.set(0);
        shortSignals.set(0);
        stopLossExecuted.set(0);
        otchetSeq.set(0);
        strategyFreeCapital.clear();
        strategyOpenPositionsCount.clear();

        synchronized (dayTrackingLock) {
            currentMarketDay = null;
            dayStartCapital = BigDecimal.ZERO;
        }
    }

    // ===================================================================
    // РАЗМЕР ПОЗИЦИИ — ИСПРАВЛЕНО!
    // ===================================================================

    private BigDecimal calculatePositionSize(BigDecimal freeCapital, StrategyConfig config) {
        // Размер позиции = процент от свободного капитала
        double positionSizePercent = config.positionSizePercent / 100.0;
        BigDecimal positionSize = freeCapital.multiply(BigDecimal.valueOf(positionSizePercent));

        // Минимальный размер позиции — 1 рубль
        if (positionSize.compareTo(BigDecimal.ONE) < 0) {
            positionSize = BigDecimal.ONE;
        }

        return positionSize.setScale(2, RoundingMode.HALF_UP);
    }

    // ===================================================================
    // ЦЕНА СТОП-ЛОССА
    // ===================================================================

    private double calculateStopLossPrice(double entryPrice, StrategyConfig config, String positionType) {
        double stopLossPercent = config.stopLossPercent / 100.0;

        if ("LONG".equals(positionType)) {
            // Для LONG: стоп-лосс ниже цены входа
            return entryPrice * (1 - stopLossPercent);
        } else {
            // Для SHORT: стоп-лосс выше цены входа
            return entryPrice * (1 + stopLossPercent);
        }
    }

    private double applySlippage(double price, boolean isBuy) {
        if (isBuy) {
            return price * (1 + SLIPPAGE_PERCENT);
        } else {
            return price * (1 - SLIPPAGE_PERCENT);
        }
    }

    // ===================================================================
    // ГЛАВНЫЙ МЕТОД СИМУЛЯЦИИ
    // ===================================================================

    public SimulationResult simulateFromData(
            Map<String, List<MinuteCandle>> minuteData,
            Map<String, Map<String, Map<String, Signal>>> aggregatedSignals,
            Map<String, Map<String, Map<String, Object>>> oscAllResults,
            Map<String, Map<String, String>> trendAllResults,
            Map<String, Map<String, Map<String, Signal>>> lcAllResults,
            List<Map<String, Object>> strategyConfigsList,
            String userId,
            Connection conn,
            String fromDate,
            String toDate) {

        resetState();

        // 1. Инициализируем конфигурации стратегий
        BigDecimal totalCapitalFromConfig = BigDecimal.ZERO;
        this.strategyConfigs = new HashMap<>();

        for (Map<String, Object> configMap : strategyConfigsList) {
            String name = (String) configMap.get("name");
            BigDecimal initialCapital = new BigDecimal(configMap.get("initial_capital").toString());
            totalCapitalFromConfig = totalCapitalFromConfig.add(initialCapital);

            StrategyConfig config = new StrategyConfig();
            config.name = name;
            config.allocation = (double) configMap.get("allocation");
            config.initialCapital = initialCapital;

            config.moneyManagement = (Map<String, Object>) configMap.get("money_management");
            config.entry = (Map<String, Object>) configMap.get("entry");
            config.signalPriority = (Map<String, Object>) configMap.get("signal_priority");
            config.trendFilter = (Map<String, Object>) configMap.get("trend_filter");

            config.positionSizePercent = getPositionSizePercent(config);
            config.stopLossPercent = getStopLossPercent(config);
            config.applyCommission = isApplyCommission(config);
            config.maxHoldingDays = getMaxHoldingDays(config);
            config.entryAtFirstMinute = isEntryAtFirstMinute(config.entry);
            config.entryHour = getEntryHour(config.entry);
            config.entryMinute = getEntryMinute(config.entry);

            strategyConfigs.put(name, config);
            strategyFreeCapital.put(name, initialCapital);
            strategyOpenPositionsCount.put(name, 0);
        }

        this.totalCapital = totalCapitalFromConfig;
        this.initialTotalCapital = totalCapitalFromConfig;
        this.maxCapital = totalCapitalFromConfig;

        // 2. Создаём директорию логов
        String logDir = "logs/" + userId + "/multi_strategy_" + System.currentTimeMillis();
        new File(logDir).mkdirs();

        tradeLogPath = logDir + "/trades.txt";
        otchetLogPath = logDir + "/otchet.log";
        initTradeLog();
        initOtchetLog();

        dayStartCapital = totalCapital;

        System.out.println("📈 ========== MULTI-STRATEGY СИМУЛЯЦИЯ v14.0 (С ПРИОРИТЕТАМИ И ТРЕНДОМ) ==========");
        System.out.println("💰 Общий капитал: " + totalCapital);
        System.out.println("📊 Стратегий: " + strategyConfigs.size());
        System.out.println("📊 Проскальзывание: " + (SLIPPAGE_PERCENT * 100) + "%");
        for (StrategyConfig config : strategyConfigs.values()) {
            System.out.println("   📊 " + config.name + ": " + config.allocation * 100 + "% → " + config.initialCapital);
        }
        System.out.println("📝 Лог сделок: " + tradeLogPath);
        System.out.println("📝 Лог отчёта: " + otchetLogPath);

        boolean useIntraday = !minuteData.isEmpty();
        System.out.println("📊 Режим симуляции: " + (useIntraday ? "ВНУТРИДНЕВНОЙ" : "ДНЕВНОЙ"));

        if (!useIntraday) {
            return simulateFromDailyData(aggregatedSignals, oscAllResults, trendAllResults, lcAllResults, userId, conn, fromDate, toDate);
        }

        long startTime = System.currentTimeMillis();

        // 3. Строим таймлайн
        List<TimelineEvent> timeline = new ArrayList<>();

        for (Map.Entry<String, List<MinuteCandle>> entry : minuteData.entrySet()) {
            String symbol = entry.getKey();
            Map<String, Map<String, Signal>> daySignals = aggregatedSignals.getOrDefault(symbol, Collections.emptyMap());

            for (MinuteCandle candle : entry.getValue()) {
                String day = toLocalDateTime(candle.timestamp).format(DAY_FORMATTER);
                Map<String, Signal> signalsForDay = daySignals.getOrDefault(day, Collections.emptyMap());

                timeline.add(new TimelineEvent(
                        candle.timestamp,
                        symbol,
                        candle.open,
                        candle.high,
                        candle.low,
                        candle.close,
                        signalsForDay
                ));
            }
        }

        timeline.sort((a, b) -> Long.compare(a.timestamp, b.timestamp));

        System.out.println("📊 Всего событий в таймлайне: " + timeline.size());

        // 4. Обрабатываем таймлайн
        Map<String, Double> lastKnownPrice = new HashMap<>();
        Map<String, Map<String, Signal>> pendingSignals = new HashMap<>();
        Map<String, String> currentDayForSymbol = new HashMap<>();
        Map<String, Boolean> entryTimeCache = new HashMap<>();

        for (int i = 0; i < timeline.size(); i++) {
            TimelineEvent event = timeline.get(i);
            if (shutdownRequested) {
                System.out.println("⚠️ Shutdown requested, stopping simulation...");
                break;
            }

            lastProcessedTimestamp = event.timestamp;

            String symbol = event.symbol;
            double open = event.open;
            double high = event.high;
            double low = event.low;
            double close = event.close;
            long timestamp = event.timestamp;
            String day = toLocalDateTime(timestamp).format(DAY_FORMATTER);

            lastKnownPrice.put(symbol, close);
            lastPrices.put(symbol, close);

            String currentDay = currentDayForSymbol.get(symbol);
            if (!day.equals(currentDay)) {
                currentDayForSymbol.put(symbol, day);
                if (!event.signalsForDay.isEmpty()) {
                    pendingSignals.put(symbol, event.signalsForDay);
                } else {
                    pendingSignals.remove(symbol);
                }
            }

            Map<String, Signal> todaysSignals = pendingSignals.get(symbol);

            if (todaysSignals != null && !todaysSignals.isEmpty()) {
                for (String strategyName : todaysSignals.keySet()) {
                    Signal signal = todaysSignals.get(strategyName);
                    if (signal == null || "NONE".equals(signal.getSignalType())) continue;

                    StrategyConfig config = strategyConfigs.get(strategyName);
                    if (config == null) continue;

                    String positionKey = symbol + "_" + strategyName;
                    Position pos = openPositions.get(positionKey);

                    // Если есть позиция — проверяем стоп-лосс и выход
                    if (pos != null) {
                        if (checkStopLoss(pos, high, low, timestamp, config)) {
                            continue;
                        }

                        if (config.maxHoldingDays > 0) {
                            long daysHeld = Duration.between(
                                    toLocalDateTime(pos.openTimestamp),
                                    toLocalDateTime(timestamp)
                            ).toDays();
                            if (daysHeld >= config.maxHoldingDays) {
                                closeByTimeout(pos, close, timestamp, config);
                                continue;
                            }
                        }

                        if (pos.strategyName.equals(strategyName)) {
                            if (pos.type.equals("LONG") && shouldExitLong(signal)) {
                                closeLong(pos, close, timestamp, config);
                                todaysSignals.remove(strategyName);
                            } else if (pos.type.equals("SHORT") && shouldExitShort(signal)) {
                                closeShort(pos, close, timestamp, config);
                                todaysSignals.remove(strategyName);
                            }
                        }
                        continue;
                    }

                    // Вход: проверяем время
                    String entryCacheKey = strategyName + "_" + timestamp;
                    Boolean isEntryTime = entryTimeCache.get(entryCacheKey);
                    if (isEntryTime == null) {
                        isEntryTime = isEntryTime(timestamp, config);
                        entryTimeCache.put(entryCacheKey, isEntryTime);
                    }

                    if (!isEntryTime) continue;

                    // Получаем сигналы из разных источников с приоритетами
                    String first = (String) config.signalPriority.getOrDefault("first", "lc");
                    String second = (String) config.signalPriority.getOrDefault("second", "oscelytor");
                    String third = (String) config.signalPriority.getOrDefault("third", "trend");

                    String trend = getTrendForSymbol(symbol, day, trendAllResults);
                    boolean entered = false;

                    // Проверяем LC (первый приоритет)
                    if ("lc".equals(first)) {
                        Signal lcSignal = getSignalFromSource(symbol, day, strategyName, lcAllResults);
                        if (lcSignal != null && !"NONE".equals(lcSignal.getSignalType())) {
                            entered = tryEnter(symbol, open, timestamp, strategyName, lcSignal, config, trend);
                            if (entered) {
                                todaysSignals.remove(strategyName);
                                continue;
                            }
                        }
                    }

                    // Проверяем Oscelytor (второй приоритет)
                    if (!entered && "oscelytor".equals(second)) {
                        Signal oscSignal = getSignalFromOscSource(symbol, day, strategyName, oscAllResults);
                        if (oscSignal != null && !"NONE".equals(oscSignal.getSignalType())) {
                            entered = tryEnter(symbol, open, timestamp, strategyName, oscSignal, config, trend);
                            if (entered) {
                                todaysSignals.remove(strategyName);
                                continue;
                            }
                        }
                    }

                    // Проверяем Trend (третий приоритет)
                    if (!entered && "trend".equals(third)) {
                        Signal trendSignal = getSignalFromTrendSource(symbol, day, strategyName, trendAllResults);
                        if (trendSignal != null && !"NONE".equals(trendSignal.getSignalType())) {
                            entered = tryEnter(symbol, open, timestamp, strategyName, trendSignal, config, trend);
                            if (entered) {
                                todaysSignals.remove(strategyName);
                            }
                        }
                    }
                }
            }

            minutesProcessed.incrementAndGet();
        }

        // Закрываем все оставшиеся позиции
        closeAllPositions();

        // ОТЛОЖЕННОЕ ЛОГИРОВАНИЕ
        flushLogs();

        // Расчёт Buy & Hold
        BigDecimal buyAndHoldReturn = calculateBuyAndHold(minuteData, fromDate, toDate);
        BigDecimal strategyReturn = getTotalCapital().subtract(initialTotalCapital)
                .divide(initialTotalCapital, 6, RoundingMode.HALF_UP);

        System.out.println("📊 СРАВНЕНИЕ С БЕНЧМАРКОМ (Buy & Hold):");
        System.out.println("   📈 Buy & Hold (портфель): " +
                buyAndHoldReturn.multiply(new BigDecimal("100")).setScale(2, RoundingMode.HALF_UP) + "%");
        System.out.println("   📈 Ваша стратегия: " +
                strategyReturn.multiply(new BigDecimal("100")).setScale(2, RoundingMode.HALF_UP) + "%");
        System.out.println("   🏆 Альфа (превышение): " +
                strategyReturn.subtract(buyAndHoldReturn).multiply(new BigDecimal("100")).setScale(2, RoundingMode.HALF_UP) + "%");

        if (strategyReturn.compareTo(buyAndHoldReturn) > 0) {
            System.out.println("   ✅ Стратегия обыграла рынок!");
        } else {
            System.out.println("   ❌ Стратегия проиграла рынку.");
        }

        long duration = System.currentTimeMillis() - startTime;
        BigDecimal finalCapital = getTotalCapital();

        System.out.println("✅ Симуляция завершена за " + duration + " ms");
        System.out.println("   Капитал: " + finalCapital.setScale(2, RoundingMode.HALF_UP) +
                " | Сделок: " + trades.size() + " | LONG: " + longSignals.get() + " | SHORT: " + shortSignals.get());
        System.out.println("📝 Полный лог сделок: " + tradeLogPath);
        System.out.println("📝 Лог отчёта: " + otchetLogPath);

        return new SimulationResult(
                "MULTI_STRATEGY",
                userId,
                totalCapitalFromConfig,
                finalCapital,
                trades.size(),
                (int) longSignals.get(),
                (int) shortSignals.get(),
                (int) stopLossExecuted.get(),
                duration,
                tradeLogPath,
                otchetLogPath
        );
    }

    // ===================================================================
    // МЕТОДЫ ДЛЯ ПОЛУЧЕНИЯ СИГНАЛОВ ИЗ РАЗНЫХ ИСТОЧНИКОВ
    // ===================================================================

    private Signal getSignalFromSource(String symbol, String date, String strategyName,
                                       Map<String, Map<String, Map<String, Signal>>> source) {
        if (source == null) return null;
        Map<String, Map<String, Signal>> symbolData = source.get(symbol);
        if (symbolData == null) return null;
        Map<String, Signal> dateData = symbolData.get(date);
        if (dateData == null) return null;
        return dateData.get(strategyName);
    }

    private Signal getSignalFromOscSource(String symbol, String date, String strategyName,
                                          Map<String, Map<String, Map<String, Object>>> oscAllResults) {
        if (oscAllResults == null) return null;
        Map<String, Map<String, Object>> symbolData = oscAllResults.get(symbol);
        if (symbolData == null) return null;
        Map<String, Object> oscData = symbolData.get(date);
        if (oscData == null) return null;

        String signalType = (String) oscData.getOrDefault("signal", "NONE");
        if ("NONE".equals(signalType)) return null;

        Signal signal = new Signal(symbol, date, signalType);
        signal.setStrength((Double) oscData.getOrDefault("strength", 1.0));
        return signal;
    }

    private Signal getSignalFromTrendSource(String symbol, String date, String strategyName,
                                            Map<String, Map<String, String>> trendAllResults) {
        if (trendAllResults == null) return null;
        Map<String, String> symbolData = trendAllResults.get(symbol);
        if (symbolData == null) return null;
        String trend = symbolData.get(date);
        if (trend == null || "NEUTRAL".equals(trend)) return null;

        String signalType = "BULLISH".equals(trend) ? "BUY" : "SELL";
        Signal signal = new Signal(symbol, date, signalType);
        signal.setStrength(0.8);
        return signal;
    }

    private String getTrendForSymbol(String symbol, String date,
                                     Map<String, Map<String, String>> trendAllResults) {
        if (trendAllResults == null) return "NEUTRAL";
        Map<String, String> symbolTrends = trendAllResults.get(symbol);
        if (symbolTrends == null) return "NEUTRAL";
        return symbolTrends.getOrDefault(date, "NEUTRAL");
    }

    // ===================================================================
    // ВСПОМОГАТЕЛЬНЫЙ МЕТОД ДЛЯ ВХОДА
    // ===================================================================

    private boolean tryEnter(String symbol, double open, long timestamp, String strategyName,
                             Signal signal, StrategyConfig config, String trend) {
        BigDecimal freeCapital = strategyFreeCapital.getOrDefault(strategyName, BigDecimal.ZERO);
        BigDecimal positionSize = calculatePositionSize(freeCapital, config);

        if (freeCapital.compareTo(positionSize) < 0) return false;

        boolean isLong = shouldEnterLong(signal) && isTrendAllowed("LONG", trend, config);
        boolean isShort = shouldEnterShort(signal) && isTrendAllowed("SHORT", trend, config);

        if (isLong) {
            double entryPrice = applySlippage(open, true);
            executeLong(symbol, entryPrice, timestamp, strategyName, positionSize, config);
            return true;
        } else if (isShort) {
            double entryPrice = applySlippage(open, false);
            executeShort(symbol, entryPrice, timestamp, strategyName, positionSize, config);
            return true;
        }
        return false;
    }

    // ===================================================================
    // ДНЕВНАЯ СИМУЛЯЦИЯ (без минут)
    // ===================================================================

    private SimulationResult simulateFromDailyData(
            Map<String, Map<String, Map<String, Signal>>> aggregatedSignals,
            Map<String, Map<String, Map<String, Object>>> oscAllResults,
            Map<String, Map<String, String>> trendAllResults,
            Map<String, Map<String, Map<String, Signal>>> lcAllResults,
            String userId,
            Connection conn,
            String fromDate,
            String toDate) {

        long startTime = System.currentTimeMillis();

        if (dataLoadService == null || conn == null) {
            System.err.println("⚠️ Невозможно загрузить цены: dataLoadService или conn = null");
            return createEmptyResult(userId, startTime);
        }

        Set<String> symbols = aggregatedSignals.keySet();
        Map<String, Map<String, BigDecimal>> dailyPrices;

        try {
            dailyPrices = dataLoadService.loadDailyPrices(conn, symbols, fromDate, toDate);
            System.out.println("📊 Загружено цен для " + dailyPrices.size() + " символов");
        } catch (Exception e) {
            System.err.println("❌ Ошибка загрузки дневных цен: " + e.getMessage());
            return createEmptyResult(userId, startTime);
        }

        List<DailySignalWithPriceAndStrategy> allSignals = new ArrayList<>();

        for (Map.Entry<String, Map<String, Map<String, Signal>>> symbolEntry : aggregatedSignals.entrySet()) {
            String symbol = symbolEntry.getKey();
            Map<String, BigDecimal> symbolPrices = dailyPrices.get(symbol);
            if (symbolPrices == null) continue;

            for (Map.Entry<String, Map<String, Signal>> dateEntry : symbolEntry.getValue().entrySet()) {
                String date = dateEntry.getKey();
                BigDecimal price = symbolPrices.get(date);
                if (price == null) continue;

                for (Map.Entry<String, Signal> strategyEntry : dateEntry.getValue().entrySet()) {
                    String strategyName = strategyEntry.getKey();
                    Signal signal = strategyEntry.getValue();

                    if (signal != null && !"NONE".equals(signal.getSignalType())) {
                        allSignals.add(new DailySignalWithPriceAndStrategy(
                                symbol, date, signal, price, strategyName
                        ));
                    }
                }
            }
        }

        allSignals.sort(Comparator.comparing(ds -> ds.date));

        System.out.println("📊 Всего дневных сигналов: " + allSignals.size());

        for (DailySignalWithPriceAndStrategy ds : allSignals) {
            String symbol = ds.symbol;
            Signal signal = ds.signal;
            BigDecimal price = ds.price;
            String date = ds.date;
            String strategyName = ds.strategyName;

            StrategyConfig config = strategyConfigs.get(strategyName);
            if (config == null) continue;

            long timestamp = toTimestamp(LocalDateTime.parse(date + "T" +
                    (config.entryAtFirstMinute ? "10:00:00" :
                            String.format("%02d:%02d:00", config.entryHour, config.entryMinute))));

            String positionKey = symbol + "_" + strategyName;
            Position pos = openPositions.get(positionKey);

            if (pos != null) {
                boolean shouldExit = (pos.type.equals("LONG") && shouldExitLong(signal)) ||
                        (pos.type.equals("SHORT") && shouldExitShort(signal));

                if (shouldExit) {
                    double exitPrice = applySlippage(price.doubleValue(), pos.type.equals("SHORT"));
                    BigDecimal exitPriceBD = BigDecimal.valueOf(exitPrice);

                    BigDecimal profit = pos.type.equals("LONG") ?
                            pos.size.multiply(exitPriceBD.subtract(pos.entryPrice).divide(pos.entryPrice, 4, RoundingMode.HALF_UP)) :
                            pos.size.multiply(pos.entryPrice.subtract(exitPriceBD).divide(pos.entryPrice, 4, RoundingMode.HALF_UP));

                    BigDecimal commission = calculateCommission(pos.size, config.applyCommission);
                    BigDecimal capitalAtClose = getTotalCapital();
                    updateTotalCapital(pos.size.add(profit).subtract(commission));
                    updateStrategyFreeCapital(strategyName, pos.size.add(profit).subtract(commission));
                    strategyOpenPositionsCount.put(strategyName, strategyOpenPositionsCount.getOrDefault(strategyName, 0) - 1);

                    long closeTimestamp = toTimestamp(LocalDateTime.parse(date + "T" + "18:00:00"));

                    trades.add(new Trade(pos.symbol, pos.type, pos.entryPrice, exitPriceBD, profit, "SIGNAL",
                            pos.openTimestamp, closeTimestamp, pos.strategyName, capitalAtClose));

                    openPositions.remove(positionKey);
                    continue;
                }
            }

            if (pos == null) {
                String trend = getTrendForSymbol(symbol, date, trendAllResults);

                String first = (String) config.signalPriority.getOrDefault("first", "lc");
                String second = (String) config.signalPriority.getOrDefault("second", "oscelytor");
                String third = (String) config.signalPriority.getOrDefault("third", "trend");

                boolean entered = false;

                if ("lc".equals(first)) {
                    Signal lcSignal = getSignalFromSource(symbol, date, strategyName, lcAllResults);
                    if (lcSignal != null && !"NONE".equals(lcSignal.getSignalType())) {
                        entered = tryEnterDaily(symbol, price, timestamp, strategyName, lcSignal, config, trend);
                    }
                }

                if (!entered && "oscelytor".equals(second)) {
                    Signal oscSignal = getSignalFromOscSource(symbol, date, strategyName, oscAllResults);
                    if (oscSignal != null && !"NONE".equals(oscSignal.getSignalType())) {
                        entered = tryEnterDaily(symbol, price, timestamp, strategyName, oscSignal, config, trend);
                    }
                }

                if (!entered && "trend".equals(third)) {
                    Signal trendSignal = getSignalFromTrendSource(symbol, date, strategyName, trendAllResults);
                    if (trendSignal != null && !"NONE".equals(trendSignal.getSignalType())) {
                        entered = tryEnterDaily(symbol, price, timestamp, strategyName, trendSignal, config, trend);
                    }
                }
            }
        }

        closeAllPositionsAtEnd(dailyPrices, toDate);

        long duration = System.currentTimeMillis() - startTime;
        BigDecimal finalCapital = getTotalCapital();

        flushLogs();

        System.out.println("✅ Дневная симуляция завершена за " + duration + " ms");
        System.out.println("   Капитал: " + finalCapital.setScale(2, RoundingMode.HALF_UP) +
                " | Сделок: " + trades.size());

        return new SimulationResult(
                "MULTI_STRATEGY",
                userId,
                totalCapital,
                finalCapital,
                trades.size(),
                (int) longSignals.get(),
                (int) shortSignals.get(),
                (int) stopLossExecuted.get(),
                duration,
                tradeLogPath,
                otchetLogPath
        );
    }

    private boolean tryEnterDaily(String symbol, BigDecimal price, long timestamp, String strategyName,
                                  Signal signal, StrategyConfig config, String trend) {
        BigDecimal freeCapital = getStrategyFreeCapital(strategyName);
        BigDecimal positionSize = calculatePositionSize(freeCapital, config);

        if (freeCapital.compareTo(positionSize) < 0) return false;

        boolean isLong = shouldEnterLong(signal) && isTrendAllowed("LONG", trend, config);
        boolean isShort = shouldEnterShort(signal) && isTrendAllowed("SHORT", trend, config);

        if (isLong) {
            double entryPrice = applySlippage(price.doubleValue(), true);
            executeLongAtDay(symbol, BigDecimal.valueOf(entryPrice), timestamp, strategyName, positionSize, config);
            return true;
        } else if (isShort) {
            double entryPrice = applySlippage(price.doubleValue(), false);
            executeShortAtDay(symbol, BigDecimal.valueOf(entryPrice), timestamp, strategyName, positionSize, config);
            return true;
        }
        return false;
    }

    // ===================================================================
    // ОПЕРАЦИИ С ПОЗИЦИЯМИ
    // ===================================================================

    private void executeLong(String symbol, double price, long timestamp, String strategyName,
                             BigDecimal size, StrategyConfig config) {
        BigDecimal bigPrice = BigDecimal.valueOf(price);
        BigDecimal commission = calculateCommission(size, config.applyCommission);

        Position position = new Position(symbol, "LONG", bigPrice, size, timestamp, strategyName);
        openPositions.put(symbol + "_" + strategyName, position);

        updateTotalCapital(size.negate().subtract(commission));
        updateStrategyFreeCapital(strategyName, size.negate().subtract(commission));
        strategyOpenPositionsCount.put(strategyName, strategyOpenPositionsCount.getOrDefault(strategyName, 0) + 1);

        longSignals.incrementAndGet();
    }

    private void executeShort(String symbol, double price, long timestamp, String strategyName,
                              BigDecimal size, StrategyConfig config) {
        BigDecimal bigPrice = BigDecimal.valueOf(price);
        BigDecimal commission = calculateCommission(size, config.applyCommission);

        Position position = new Position(symbol, "SHORT", bigPrice, size, timestamp, strategyName);
        openPositions.put(symbol + "_" + strategyName, position);

        updateTotalCapital(size.negate().subtract(commission));
        updateStrategyFreeCapital(strategyName, size.negate().subtract(commission));
        strategyOpenPositionsCount.put(strategyName, strategyOpenPositionsCount.getOrDefault(strategyName, 0) + 1);

        shortSignals.incrementAndGet();
    }

    private void executeLongAtDay(String symbol, BigDecimal price, long timestamp, String strategyName,
                                  BigDecimal size, StrategyConfig config) {
        BigDecimal commission = calculateCommission(size, config.applyCommission);

        Position position = new Position(symbol, "LONG", price, size, timestamp, strategyName);
        openPositions.put(symbol + "_" + strategyName, position);

        updateTotalCapital(size.negate().subtract(commission));
        updateStrategyFreeCapital(strategyName, size.negate().subtract(commission));
        strategyOpenPositionsCount.put(strategyName, strategyOpenPositionsCount.getOrDefault(strategyName, 0) + 1);

        longSignals.incrementAndGet();
    }

    private void executeShortAtDay(String symbol, BigDecimal price, long timestamp, String strategyName,
                                   BigDecimal size, StrategyConfig config) {
        BigDecimal commission = calculateCommission(size, config.applyCommission);

        Position position = new Position(symbol, "SHORT", price, size, timestamp, strategyName);
        openPositions.put(symbol + "_" + strategyName, position);

        updateTotalCapital(size.negate().subtract(commission));
        updateStrategyFreeCapital(strategyName, size.negate().subtract(commission));
        strategyOpenPositionsCount.put(strategyName, strategyOpenPositionsCount.getOrDefault(strategyName, 0) + 1);

        shortSignals.incrementAndGet();
    }

    // ===================================================================
    // ПРОВЕРКА СТОП-ЛОССА — ИСПРАВЛЕНО!
    // ===================================================================

    private boolean checkStopLoss(Position pos, double high, double low, long timestamp, StrategyConfig config) {
        // Цена стоп-лосса
        double stopPrice = calculateStopLossPrice(pos.entryPrice.doubleValue(), config, pos.type);

        boolean shouldStop = false;
        if (pos.type.equals("LONG")) {
            // Для LONG: стоп-лосс срабатывает, если low <= stopPrice
            shouldStop = low <= stopPrice;
        } else {
            // Для SHORT: стоп-лосс срабатывает, если high >= stopPrice
            shouldStop = high >= stopPrice;
        }

        if (shouldStop) {
            // Цена выхода по стоп-лоссу с учётом проскальзывания
            double exitPrice = applySlippage(stopPrice, pos.type.equals("SHORT"));
            BigDecimal exitPriceBD = BigDecimal.valueOf(exitPrice);

            // Расчёт убытка от размера позиции
            BigDecimal profit = pos.type.equals("LONG") ?
                    pos.size.multiply(exitPriceBD.subtract(pos.entryPrice).divide(pos.entryPrice, 4, RoundingMode.HALF_UP)) :
                    pos.size.multiply(pos.entryPrice.subtract(exitPriceBD).divide(pos.entryPrice, 4, RoundingMode.HALF_UP));

            BigDecimal commission = calculateCommission(pos.size, config.applyCommission);
            BigDecimal capitalChange = pos.size.add(profit).subtract(commission);
            BigDecimal capitalAtClose = getTotalCapital();

            updateTotalCapital(capitalChange);
            updateStrategyFreeCapital(pos.strategyName, capitalChange);
            strategyOpenPositionsCount.put(pos.strategyName, strategyOpenPositionsCount.getOrDefault(pos.strategyName, 0) - 1);

            trades.add(new Trade(pos.symbol, pos.type, pos.entryPrice, exitPriceBD, profit, "STOP_LOSS",
                    pos.openTimestamp, timestamp, pos.strategyName, capitalAtClose));

            openPositions.remove(pos.symbol + "_" + pos.strategyName);
            stopLossExecuted.incrementAndGet();
            return true;
        }
        return false;
    }

    private void closeByTimeout(Position pos, double currentPrice, long timestamp, StrategyConfig config) {
        double exitPrice = applySlippage(currentPrice, pos.type.equals("SHORT"));
        BigDecimal exitPriceBD = BigDecimal.valueOf(exitPrice);

        BigDecimal profit = pos.type.equals("LONG") ?
                pos.size.multiply(exitPriceBD.subtract(pos.entryPrice).divide(pos.entryPrice, 4, RoundingMode.HALF_UP)) :
                pos.size.multiply(pos.entryPrice.subtract(exitPriceBD).divide(pos.entryPrice, 4, RoundingMode.HALF_UP));

        BigDecimal commission = calculateCommission(pos.size, config.applyCommission);
        BigDecimal capitalChange = pos.size.add(profit).subtract(commission);
        BigDecimal capitalAtClose = getTotalCapital();

        updateTotalCapital(capitalChange);
        updateStrategyFreeCapital(pos.strategyName, capitalChange);
        strategyOpenPositionsCount.put(pos.strategyName, strategyOpenPositionsCount.getOrDefault(pos.strategyName, 0) - 1);

        trades.add(new Trade(pos.symbol, pos.type, pos.entryPrice, exitPriceBD, profit, "TIMEOUT",
                pos.openTimestamp, timestamp, pos.strategyName, capitalAtClose));

        openPositions.remove(pos.symbol + "_" + pos.strategyName);
    }

    private void closeLong(Position pos, double currentPrice, long timestamp, StrategyConfig config) {
        double exitPrice = applySlippage(currentPrice, false);
        BigDecimal exitPriceBD = BigDecimal.valueOf(exitPrice);

        BigDecimal profit = pos.size.multiply(exitPriceBD.subtract(pos.entryPrice).divide(pos.entryPrice, 4, RoundingMode.HALF_UP));
        BigDecimal commission = calculateCommission(pos.size, config.applyCommission);
        BigDecimal capitalChange = pos.size.add(profit).subtract(commission);
        BigDecimal capitalAtClose = getTotalCapital();

        updateTotalCapital(capitalChange);
        updateStrategyFreeCapital(pos.strategyName, capitalChange);
        strategyOpenPositionsCount.put(pos.strategyName, strategyOpenPositionsCount.getOrDefault(pos.strategyName, 0) - 1);

        trades.add(new Trade(pos.symbol, "LONG", pos.entryPrice, exitPriceBD, profit, "REVERSAL",
                pos.openTimestamp, timestamp, pos.strategyName, capitalAtClose));

        openPositions.remove(pos.symbol + "_" + pos.strategyName);
    }

    private void closeShort(Position pos, double currentPrice, long timestamp, StrategyConfig config) {
        double exitPrice = applySlippage(currentPrice, true);
        BigDecimal exitPriceBD = BigDecimal.valueOf(exitPrice);

        BigDecimal profit = pos.size.multiply(pos.entryPrice.subtract(exitPriceBD).divide(pos.entryPrice, 4, RoundingMode.HALF_UP));
        BigDecimal commission = calculateCommission(pos.size, config.applyCommission);
        BigDecimal capitalChange = pos.size.add(profit).subtract(commission);
        BigDecimal capitalAtClose = getTotalCapital();

        updateTotalCapital(capitalChange);
        updateStrategyFreeCapital(pos.strategyName, capitalChange);
        strategyOpenPositionsCount.put(pos.strategyName, strategyOpenPositionsCount.getOrDefault(pos.strategyName, 0) - 1);

        trades.add(new Trade(pos.symbol, "SHORT", pos.entryPrice, exitPriceBD, profit, "REVERSAL",
                pos.openTimestamp, timestamp, pos.strategyName, capitalAtClose));

        openPositions.remove(pos.symbol + "_" + pos.strategyName);
    }

    private void closeAllPositions() {
        List<String> keys = new ArrayList<>(openPositions.keySet());
        long maxTimestamp = lastProcessedTimestamp;

        for (String key : keys) {
            Position pos = openPositions.get(key);
            if (pos == null) continue;

            double lastPrice = lastPrices.getOrDefault(pos.symbol, pos.entryPrice.doubleValue());
            double exitPrice = applySlippage(lastPrice, pos.type.equals("SHORT"));
            BigDecimal exitPriceBD = BigDecimal.valueOf(exitPrice);

            BigDecimal profit = pos.type.equals("LONG") ?
                    pos.size.multiply(exitPriceBD.subtract(pos.entryPrice).divide(pos.entryPrice, 4, RoundingMode.HALF_UP)) :
                    pos.size.multiply(pos.entryPrice.subtract(exitPriceBD).divide(pos.entryPrice, 4, RoundingMode.HALF_UP));

            StrategyConfig config = strategyConfigs.get(pos.strategyName);
            BigDecimal commission = config != null ? calculateCommission(pos.size, config.applyCommission) : BigDecimal.ZERO;
            BigDecimal capitalChange = pos.size.add(profit).subtract(commission);
            BigDecimal capitalAtClose = getTotalCapital();

            updateTotalCapital(capitalChange);
            updateStrategyFreeCapital(pos.strategyName, capitalChange);
            strategyOpenPositionsCount.put(pos.strategyName, strategyOpenPositionsCount.getOrDefault(pos.strategyName, 0) - 1);

            trades.add(new Trade(pos.symbol, pos.type, pos.entryPrice, exitPriceBD, profit, "FORCED_CLOSE",
                    pos.openTimestamp, maxTimestamp, pos.strategyName, capitalAtClose));

            openPositions.remove(key);
        }
    }

    private void closeAllPositionsAtEnd(Map<String, Map<String, BigDecimal>> dailyPrices, String toDate) {
        List<String> keys = new ArrayList<>(openPositions.keySet());

        for (String key : keys) {
            Position pos = openPositions.get(key);
            if (pos == null) continue;

            BigDecimal price = null;
            Map<String, BigDecimal> symbolPrices = dailyPrices.get(pos.symbol);
            if (symbolPrices != null) {
                price = symbolPrices.get(toDate);
            }
            if (price == null) price = pos.entryPrice;

            double exitPrice = applySlippage(price.doubleValue(), pos.type.equals("SHORT"));
            BigDecimal exitPriceBD = BigDecimal.valueOf(exitPrice);

            long timestamp = toTimestamp(LocalDateTime.parse(toDate + "T" + "18:00:00"));

            BigDecimal profit = pos.type.equals("LONG") ?
                    pos.size.multiply(exitPriceBD.subtract(pos.entryPrice).divide(pos.entryPrice, 4, RoundingMode.HALF_UP)) :
                    pos.size.multiply(pos.entryPrice.subtract(exitPriceBD).divide(pos.entryPrice, 4, RoundingMode.HALF_UP));

            StrategyConfig config = strategyConfigs.get(pos.strategyName);
            BigDecimal commission = config != null ? calculateCommission(pos.size, config.applyCommission) : BigDecimal.ZERO;
            BigDecimal capitalChange = pos.size.add(profit).subtract(commission);
            BigDecimal capitalAtClose = getTotalCapital();

            updateTotalCapital(capitalChange);
            updateStrategyFreeCapital(pos.strategyName, capitalChange);
            strategyOpenPositionsCount.put(pos.strategyName, strategyOpenPositionsCount.getOrDefault(pos.strategyName, 0) - 1);

            trades.add(new Trade(pos.symbol, pos.type, pos.entryPrice, exitPriceBD, profit, "FORCED_CLOSE",
                    pos.openTimestamp, timestamp, pos.strategyName, capitalAtClose));

            openPositions.remove(key);
        }
    }

    // ===================================================================
    // ВСПОМОГАТЕЛЬНЫЕ МЕТОДЫ ДЛЯ КОНФИГОВ
    // ===================================================================

    private static class StrategyConfig {
        String name;
        double allocation;
        BigDecimal initialCapital;
        Map<String, Object> moneyManagement;
        Map<String, Object> entry;
        Map<String, Object> signalPriority;
        Map<String, Object> trendFilter;

        double positionSizePercent;
        double stopLossPercent;
        boolean applyCommission;
        int maxHoldingDays;
        boolean entryAtFirstMinute;
        int entryHour;
        int entryMinute;
    }

    private double getPositionSizePercent(StrategyConfig config) {
        if (config.moneyManagement == null) return 2.0;
        Object val = config.moneyManagement.get("position_size_percent");
        if (val == null) return 2.0;
        if (val instanceof Number) return ((Number) val).doubleValue();
        return Double.parseDouble(val.toString());
    }

    private double getStopLossPercent(StrategyConfig config) {
        if (config.moneyManagement == null) return 2.0;
        Object val = config.moneyManagement.get("stop_loss_percent");
        if (val == null) return 2.0;
        if (val instanceof Number) return ((Number) val).doubleValue();
        return Double.parseDouble(val.toString());
    }

    private boolean isApplyCommission(StrategyConfig config) {
        if (config.moneyManagement == null) return false;
        Object val = config.moneyManagement.get("apply_commission");
        if (val == null) return false;
        if (val instanceof Boolean) return (Boolean) val;
        return Boolean.parseBoolean(val.toString());
    }

    private int getMaxHoldingDays(StrategyConfig config) {
        if (config.moneyManagement == null) return 0;
        Object val = config.moneyManagement.get("max_holding_days");
        if (val == null) return 0;
        if (val instanceof Number) return ((Number) val).intValue();
        return Integer.parseInt(val.toString());
    }

    private boolean isEntryAtFirstMinute(Map<String, Object> entry) {
        if (entry == null) return true;
        Object val = entry.get("entry_at_first_minute");
        if (val == null) return true;
        if (val instanceof Boolean) return (Boolean) val;
        return Boolean.parseBoolean(val.toString());
    }

    private int getEntryHour(Map<String, Object> entry) {
        if (entry == null) return 10;
        Object val = entry.get("hour");
        if (val == null) return 10;
        if (val instanceof Number) return ((Number) val).intValue();
        return Integer.parseInt(val.toString());
    }

    private int getEntryMinute(Map<String, Object> entry) {
        if (entry == null) return 0;
        Object val = entry.get("minute");
        if (val == null) return 0;
        if (val instanceof Number) return ((Number) val).intValue();
        return Integer.parseInt(val.toString());
    }

    private boolean isEntryTime(long timestamp, StrategyConfig config) {
        if (config.entryAtFirstMinute) return true;
        LocalDateTime time = toLocalDateTime(timestamp);
        return time.getHour() == config.entryHour && time.getMinute() == config.entryMinute;
    }

    private BigDecimal getStrategyFreeCapital(String strategyName) {
        return strategyFreeCapital.getOrDefault(strategyName, BigDecimal.ZERO);
    }

    private void updateStrategyFreeCapital(String strategyName, BigDecimal delta) {
        strategyFreeCapital.compute(strategyName, (k, v) -> {
            if (v == null) return delta;
            return v.add(delta);
        });
    }

    private boolean isTrendAllowed(String direction, String trend, StrategyConfig config) {
        if (config.trendFilter == null) return true;
        boolean enabled = (boolean) config.trendFilter.getOrDefault("enabled", false);
        if (!enabled) return true;

        String bullishRule = (String) config.trendFilter.getOrDefault("bullish", "LONG_ONLY");
        String bearishRule = (String) config.trendFilter.getOrDefault("bearish", "SHORT_ONLY");
        String neutralRule = (String) config.trendFilter.getOrDefault("neutral", "BOTH");

        if ("LONG".equals(direction)) {
            if ("BULLISH".equals(trend) && "LONG_ONLY".equals(bullishRule)) return true;
            if ("BEARISH".equals(trend) && "SHORT_ONLY".equals(bearishRule)) return false;
            return "BOTH".equals(neutralRule);
        } else {
            if ("BEARISH".equals(trend) && "SHORT_ONLY".equals(bearishRule)) return true;
            if ("BULLISH".equals(trend) && "LONG_ONLY".equals(bullishRule)) return false;
            return "BOTH".equals(neutralRule);
        }
    }

    // ===================================================================
    // МЕТОДЫ СТРАТЕГИЙ (вход/выход по сигналу)
    // ===================================================================

    private boolean shouldEnterLong(Signal signal) {
        if (signal == null) return false;
        String signalType = signal.getSignalType();
        return "BUY".equals(signalType) || "STRONG_BUY".equals(signalType) || "GOLDEN_CROSS".equals(signal.getCrossType());
    }

    private boolean shouldEnterShort(Signal signal) {
        if (signal == null) return false;
        String signalType = signal.getSignalType();
        return "SELL".equals(signalType) || "STRONG_SELL".equals(signalType) || "DEATH_CROSS".equals(signal.getCrossType());
    }

    private boolean shouldExitLong(Signal signal) {
        if (signal == null) return false;
        String signalType = signal.getSignalType();
        return "SELL".equals(signalType) || "STRONG_SELL".equals(signalType) || "DEATH_CROSS".equals(signal.getCrossType());
    }

    private boolean shouldExitShort(Signal signal) {
        if (signal == null) return false;
        String signalType = signal.getSignalType();
        return "BUY".equals(signalType) || "STRONG_BUY".equals(signalType) || "GOLDEN_CROSS".equals(signal.getCrossType());
    }

    // ===================================================================
    // BUY & HOLD (бенчмарк)
    // ===================================================================

    private BigDecimal calculateBuyAndHold(Map<String, List<MinuteCandle>> minuteData, String fromDate, String toDate) {
        Map<String, Double> firstPrices = new HashMap<>();
        Map<String, Double> lastPrices = new HashMap<>();

        for (Map.Entry<String, List<MinuteCandle>> entry : minuteData.entrySet()) {
            String symbol = entry.getKey();
            List<MinuteCandle> candles = entry.getValue();

            if (candles.isEmpty()) continue;

            double firstPrice = candles.get(0).open;
            double lastPrice = candles.get(candles.size() - 1).close;

            firstPrices.put(symbol, firstPrice);
            lastPrices.put(symbol, lastPrice);
        }

        BigDecimal totalReturn = BigDecimal.ZERO;
        int count = 0;

        for (String symbol : firstPrices.keySet()) {
            double first = firstPrices.get(symbol);
            double last = lastPrices.get(symbol);

            if (first == 0) continue;

            double returnPct = (last - first) / first;
            totalReturn = totalReturn.add(BigDecimal.valueOf(returnPct));
            count++;
        }

        if (count == 0) return BigDecimal.ZERO;

        return totalReturn.divide(BigDecimal.valueOf(count), 6, RoundingMode.HALF_UP);
    }

    // ===================================================================
    // ЛОГИРОВАНИЕ
    // ===================================================================

    private void initTradeLog() {
        synchronized (logLock) {
            try (PrintWriter w = new PrintWriter(new FileWriter(tradeLogPath, false))) {
                w.println("=".repeat(160));
                w.println("📈 MULTI-STRATEGY - ДЕТАЛЬНЫЙ ЛОГ СДЕЛОК");
                w.println("   Общий капитал: " + totalCapital.setScale(2, RoundingMode.HALF_UP));
                w.println("   Проскальзывание: " + (SLIPPAGE_PERCENT * 100) + "%");
                w.println("=".repeat(160));
                w.println(String.format("%-17s | %-17s | %-10s | %-6s | %-10s | %12s | %12s | %8s | %12s | %-20s | %12s",
                        "ДАТА ВХОДА", "ДАТА ВЫХОДА", "СТРАТЕГИЯ", "ТИП", "СИМВОЛ",
                        "ЦЕНА ВХОДА", "ЦЕНА ВЫХОДА", "P&L %", "P&L АБС", "ПРИЧИНА", "КАПИТАЛ"));
                w.println("-".repeat(160));
            } catch (Exception e) {
                System.err.println("⚠️ Ошибка при создании лога сделок: " + e.getMessage());
            }
        }
    }

    private void initOtchetLog() {
        synchronized (logLock) {
            try {
                this.otchetLogWriter = new PrintWriter(new FileWriter(otchetLogPath, false));
                otchetLogWriter.println("OTCHET LOG — MULTI-STRATEGY — " + LocalDateTime.now());
                otchetLogWriter.println("=".repeat(120));
                otchetLogWriter.flush();
            } catch (Exception e) {
                System.err.println("❌ Ошибка при создании лога отчета: " + e.getMessage());
            }
        }
    }

    private void sendOtchetEvent(Map<String, Object> event) {
        // Логирование в реальном времени отключено
    }

    private void flushLogs() {
        synchronized (logLock) {
            if (tradeLogPath == null) return;

            trades.sort(Comparator.comparing(t -> t.openTimestamp));

            BigDecimal runningCapital = initialTotalCapital;

            try (PrintWriter w = new PrintWriter(new FileWriter(tradeLogPath, true))) {
                for (Trade t : trades) {
                    BigDecimal totalCost = t.entryPrice.multiply(t.size);
                    BigDecimal profitPercent = BigDecimal.ZERO;
                    if (totalCost.compareTo(BigDecimal.ZERO) != 0) {
                        profitPercent = t.profit
                                .multiply(new BigDecimal("100"))
                                .divide(totalCost, 2, RoundingMode.HALF_UP);
                    }

                    runningCapital = runningCapital.add(t.profit);

                    w.println(String.format("%-17s | %-17s | %-10s | %-6s | %-10s | %12s | %12s | %+7.2f%% | %12s | %-20s | %12s",
                            toLocalDateTime(t.openTimestamp).format(TRADE_TIME_FORMATTER),
                            toLocalDateTime(t.closeTimestamp).format(TRADE_TIME_FORMATTER),
                            t.strategyName,
                            t.type,
                            t.symbol,
                            t.entryPrice.setScale(2, RoundingMode.HALF_UP),
                            t.exitPrice.setScale(2, RoundingMode.HALF_UP),
                            profitPercent,
                            t.profit.setScale(2, RoundingMode.HALF_UP),
                            t.reason,
                            runningCapital.setScale(2, RoundingMode.HALF_UP)
                    ));
                }
            } catch (Exception ignored) {}

            try (PrintWriter w = new PrintWriter(new FileWriter(tradeLogPath, true))) {
                BigDecimal finalCapital = getTotalCapital();
                BigDecimal totalProfit = finalCapital.subtract(initialTotalCapital);
                BigDecimal totalProfitPercent = totalProfit.divide(initialTotalCapital, 6, RoundingMode.HALF_UP)
                        .multiply(new BigDecimal("100"));

                w.println("-".repeat(160));
                w.println("ИТОГОВАЯ СТАТИСТИКА:");
                w.println();
                w.printf("   Начальный капитал:    %s%n", initialTotalCapital.setScale(2, RoundingMode.HALF_UP));
                w.printf("   Конечный капитал:     %s%n", finalCapital.setScale(2, RoundingMode.HALF_UP));
                w.printf("   Общая прибыль:        %s (%+.2f%%)%n",
                        totalProfit.setScale(2, RoundingMode.HALF_UP), totalProfitPercent);
                w.printf("   Максимальный капитал: %s%n", maxCapital.setScale(2, RoundingMode.HALF_UP));
                w.println();
                w.printf("   Всего сделок:         %d%n", trades.size());
                w.printf("   LONG сигналов:        %d%n", longSignals.get());
                w.printf("   SHORT сигналов:       %d%n", shortSignals.get());
                w.printf("   Стоп-лоссов:          %d%n", stopLossExecuted.get());

                w.println();
                w.println("   СТАТИСТИКА ПО СТРАТЕГИЯМ:");
                Map<String, List<Trade>> tradesByStrategy = new HashMap<>();
                for (Trade t : trades) {
                    tradesByStrategy.computeIfAbsent(t.strategyName, k -> new ArrayList<>()).add(t);
                }

                for (Map.Entry<String, List<Trade>> entry : tradesByStrategy.entrySet()) {
                    String strategyName = entry.getKey();
                    List<Trade> strategyTrades = entry.getValue();
                    long wins = strategyTrades.stream().filter(t -> t.profit.compareTo(BigDecimal.ZERO) > 0).count();
                    w.printf("      %s: %d сделок, %d прибыльных (%.2f%%), %d убыточных%n",
                            strategyName,
                            strategyTrades.size(),
                            wins,
                            (double) wins / strategyTrades.size() * 100,
                            strategyTrades.size() - wins);
                }

                w.println("=".repeat(160));
            } catch (Exception ignored) {}

            if (otchetLogWriter != null) {
                otchetLogWriter.println();
                otchetLogWriter.println("=".repeat(120));
                otchetLogWriter.println("OTCHET LOG CLOSED — " + LocalDateTime.now());
                otchetLogWriter.println("Total events: " + otchetSeq.get());
                otchetLogWriter.close();
                otchetLogWriter = null;
            }

            System.out.println("📤 Отчет сохранен: " + otchetLogPath + " (" + otchetSeq.get() + " событий)");
        }
    }

    // ===================================================================
    // ВНУТРЕННИЕ КЛАССЫ
    // ===================================================================

    private static class TimelineEvent {
        final long timestamp;
        final String symbol;
        final double open;
        final double high;
        final double low;
        final double close;
        final Map<String, Signal> signalsForDay;

        TimelineEvent(long timestamp, String symbol, double open, double high, double low, double close,
                      Map<String, Signal> signalsForDay) {
            this.timestamp = timestamp;
            this.symbol = symbol;
            this.open = open;
            this.high = high;
            this.low = low;
            this.close = close;
            this.signalsForDay = signalsForDay;
        }
    }

    private static class Position {
        final String symbol;
        final String type;
        final BigDecimal entryPrice;
        final BigDecimal size;
        final long openTimestamp;
        final String strategyName;

        Position(String s, String t, BigDecimal p, BigDecimal sz, long ot, String strategy) {
            symbol = s;
            type = t;
            entryPrice = p;
            size = sz;
            openTimestamp = ot;
            strategyName = strategy;
        }

        LocalDateTime getOpenTime() {
            return LocalDateTime.ofInstant(
                    java.time.Instant.ofEpochMilli(openTimestamp),
                    ZoneId.systemDefault()
            );
        }
    }

    private static class Trade {
        final String symbol;
        final String type;
        final BigDecimal entryPrice;
        final BigDecimal exitPrice;
        final BigDecimal profit;
        final String reason;
        final long openTimestamp;
        final long closeTimestamp;
        final String strategyName;
        final BigDecimal size;
        final BigDecimal capitalAtClose;

        Trade(String s, String t, BigDecimal e, BigDecimal x, BigDecimal p, String r,
              long ot, long ct, String strategy, BigDecimal capitalAtClose) {
            symbol = s;
            type = t;
            entryPrice = e;
            exitPrice = x;
            profit = p;
            reason = r;
            openTimestamp = ot;
            closeTimestamp = ct;
            strategyName = strategy;
            this.size = e;
            this.capitalAtClose = capitalAtClose;
        }
    }

    private static class DailySignalWithPriceAndStrategy {
        final String symbol;
        final String date;
        final Signal signal;
        final BigDecimal price;
        final String strategyName;

        DailySignalWithPriceAndStrategy(String symbol, String date, Signal signal,
                                        BigDecimal price, String strategyName) {
            this.symbol = symbol;
            this.date = date;
            this.signal = signal;
            this.price = price;
            this.strategyName = strategyName;
        }
    }

    private SimulationResult createEmptyResult(String userId, long startTime) {
        long duration = System.currentTimeMillis() - startTime;
        return new SimulationResult(
                "MULTI_STRATEGY",
                userId,
                totalCapital,
                totalCapital,
                0, 0, 0, 0,
                duration,
                tradeLogPath,
                otchetLogPath
        );
    }

    private final AtomicLong minutesProcessed = new AtomicLong(0);

    public SimulationResult simulateFromData(
            Map<String, List<MinuteCandle>> minuteData,
            Map<String, Map<String, Signal>> signalMap,
            String strategyName,
            Map<String, Object> meConfig,
            String userId,
            Connection conn,
            String fromDate,
            String toDate) {

        System.err.println("⚠️ Вызван устаревший метод simulateFromData с одной стратегией.");
        System.err.println("   Используйте метод с aggregatedSignals для multi-strategy режима.");
        return createEmptyResult(userId, System.currentTimeMillis());
    }
}