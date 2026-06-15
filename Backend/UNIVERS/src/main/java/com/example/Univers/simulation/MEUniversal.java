package com.example.Univers.simulation;

import com.example.Univers.model.SimulationResult;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.datatype.jsr310.JavaTimeModule;
import com.example.Univers.model.Signal;
import com.example.Univers.service.DataLoadService;

import java.io.File;
import java.io.FileWriter;
import java.io.PrintWriter;
import java.math.BigDecimal;
import java.math.RoundingMode;
import java.sql.Connection;
import java.sql.SQLException;
import java.time.Duration;
import java.time.LocalDateTime;
import java.time.ZoneId;
import java.time.format.DateTimeFormatter;
import java.util.*;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.atomic.AtomicLong;
import java.util.concurrent.locks.ReentrantReadWriteLock;

/**
 * MEUniversal v11.0 — THREAD-SAFE с оптимизацией памяти
 * - Цены в свечах: double (экономия памяти ~50%)
 * - Время: long timestamp (экономия памяти ~40%)
 * - Капитал: BigDecimal (деньги — точность обязательна)
 */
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

    // ========== КОНФИГУРАЦИЯ ==========
    private BigDecimal initialCapital;
    private BigDecimal currentCapital;
    private BigDecimal maxCapital;
    private BigDecimal positionSizePercent;
    private BigDecimal stopLossPercent;
    private boolean applyCommission;
    private int maxHoldingDays;
    private boolean entryAtFirstMinute;
    private int entryHour;
    private int entryMinute;
    private String signalPriorityFirst;
    private String signalPrioritySecond;
    private String signalPriorityThird;
    private boolean trendFilterEnabled;
    private String bullishRule;
    private String bearishRule;
    private String neutralRule;

    // Фиксированная комиссия 0.05%
    private static final BigDecimal COMMISSION_RATE = new BigDecimal("0.0005");

    // ========== ПОТОКОБЕЗОПАСНЫЕ СТРУКТУРЫ ==========
    private final Map<String, Position> openPositions = new ConcurrentHashMap<>();
    private final Map<String, Double> lastPrices = new ConcurrentHashMap<>(); // double для цен
    private final List<Trade> trades = Collections.synchronizedList(new ArrayList<>());
    private final ReentrantReadWriteLock capitalLock = new ReentrantReadWriteLock();

    private final AtomicLong minutesProcessed = new AtomicLong(0);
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

    // ========== DataLoadService для загрузки цен ==========
    private DataLoadService dataLoadService;

    // ========== КОНСТРУКТОРЫ ==========
    public MEUniversal() {
        this.dataLoadService = null;
    }

    public MEUniversal(DataLoadService dataLoadService) {
        this.dataLoadService = dataLoadService;
    }

    // ========== ОПТИМИЗИРОВАННЫЙ КЛАСС СВЕЧИ ==========

    /**
     * Оптимизированная свеча для экономии памяти
     * - price: double (цена не требует BigDecimal)
     * - timestamp: long (вместо LocalDateTime)
     */
    public static class MinuteCandle {
        public final String symbol;
        public final double price;      // double — цена, не деньги
        public final long timestamp;    // миллисекунды с 1970-01-01

        public MinuteCandle(String symbol, double price, long timestamp) {
            this.symbol = symbol;
            this.price = price;
            this.timestamp = timestamp;
        }

        public MinuteCandle(String symbol, double price, LocalDateTime time) {
            this(symbol, price, time.atZone(ZoneId.systemDefault()).toInstant().toEpochMilli());
        }

        public LocalDateTime toLocalDateTime() {
            return LocalDateTime.ofInstant(
                    java.time.Instant.ofEpochMilli(timestamp),
                    ZoneId.systemDefault()
            );
        }
    }

    // ========== ВСПОМОГАТЕЛЬНЫЕ МЕТОДЫ ==========

    private LocalDateTime toLocalDateTime(long timestamp) {
        return LocalDateTime.ofInstant(
                java.time.Instant.ofEpochMilli(timestamp),
                ZoneId.systemDefault()
        );
    }

    private long toTimestamp(LocalDateTime time) {
        return time.atZone(ZoneId.systemDefault()).toInstant().toEpochMilli();
    }

    /**
     * Расчёт комиссии (immutable, потокобезопасен)
     */
    private BigDecimal calculateCommission(BigDecimal amount) {
        if (!applyCommission) return BigDecimal.ZERO;
        return amount.multiply(COMMISSION_RATE).setScale(2, RoundingMode.HALF_UP);
    }

    /**
     * Потокобезопасное обновление капитала
     */
    private void updateCapital(BigDecimal delta) {
        capitalLock.writeLock().lock();
        try {
            currentCapital = currentCapital.add(delta);
            if (currentCapital.compareTo(maxCapital) > 0) {
                maxCapital = currentCapital;
            }
        } finally {
            capitalLock.writeLock().unlock();
        }
    }

    /**
     * Потокобезопасное чтение капитала
     */
    private BigDecimal getCurrentCapital() {
        capitalLock.readLock().lock();
        try {
            return currentCapital;
        } finally {
            capitalLock.readLock().unlock();
        }
    }

    /**
     * Сброс состояния перед новой симуляцией
     */
    private void resetState() {
        openPositions.clear();
        lastPrices.clear();
        trades.clear();
        minutesProcessed.set(0);
        longSignals.set(0);
        shortSignals.set(0);
        stopLossExecuted.set(0);
        otchetSeq.set(0);

        synchronized (dayTrackingLock) {
            currentMarketDay = null;
            dayStartCapital = BigDecimal.ZERO;
        }
    }

    /**
     * Симуляция с глобальным временным таймлайном (ОПТИМИЗИРОВАННАЯ)
     */
    public SimulationResult simulateFromData(
            Map<String, List<MinuteCandle>> minuteData,
            Map<String, Map<String, Signal>> signalMap,
            String strategyName,
            Map<String, Object> meConfig,
            String userId,
            Connection conn) {

        resetState();
        parseConfig(meConfig);

        // Создаём уникальную директорию для логов
        String logDir = "logs/" + userId + "/" + strategyName + "_" + System.currentTimeMillis();
        new File(logDir).mkdirs();

        tradeLogPath = logDir + "/trades.txt";
        otchetLogPath = logDir + "/otchet.log";
        initTradeLog(strategyName);
        initOtchetLog(strategyName);

        dayStartCapital = initialCapital;

        System.out.println("📈 ========== ME: " + strategyName.toUpperCase() + " СИМУЛЯЦИЯ v11.0 ==========");
        System.out.println("💰 Капитал: " + initialCapital);
        System.out.println("📊 Позиция: " + positionSizePercent.multiply(new BigDecimal("100")) + "%");
        System.out.println("🛑 Стоп-лосс: " + stopLossPercent.multiply(new BigDecimal("100")) + "%");
        System.out.println("📋 Комиссия: " + (applyCommission ? "0.05%" : "выключена"));
        System.out.println("🎯 Приоритет: " + signalPriorityFirst + " → " + signalPrioritySecond + " → " + signalPriorityThird);
        System.out.println("📝 Лог сделок: " + tradeLogPath);
        System.out.println("📝 Лог отчёта: " + otchetLogPath);

        // ========== ОПТИМИЗАЦИЯ: если нет минутных данных, используем дневные ==========
        boolean useIntraday = !minuteData.isEmpty();
        System.out.println("📊 Режим симуляции: " + (useIntraday ? "ВНУТРИДНЕВНОЙ" : "ДНЕВНОЙ"));

        if (!useIntraday) {
            return simulateFromDailyData(signalMap, strategyName, userId, conn);
        }
        // ============================================================

        long startTime = System.currentTimeMillis();

        // ========== 1. СОБИРАЕМ ВСЕ МИНУТКИ В ЕДИНЫЙ ТАЙМЛАЙН ==========
        List<TimelineEvent> timeline = new ArrayList<>();

        for (Map.Entry<String, List<MinuteCandle>> entry : minuteData.entrySet()) {
            String symbol = entry.getKey();
            Map<String, Signal> daySignals = signalMap.getOrDefault(symbol, Collections.emptyMap());

            for (MinuteCandle candle : entry.getValue()) {
                String day = toLocalDateTime(candle.timestamp).format(DAY_FORMATTER);
                Signal signalForDay = daySignals.get(day);

                timeline.add(new TimelineEvent(
                        candle.timestamp,
                        symbol,
                        candle.price,
                        signalForDay
                ));
            }
        }

        // Сортируем по времени
        timeline.sort((a, b) -> Long.compare(a.timestamp, b.timestamp));

        System.out.println("📊 Всего событий в таймлайне: " + timeline.size());

        // ========== 2. ОБРАБАТЫВАЕМ ПО ГЛОБАЛЬНОМУ ВРЕМЕНИ ==========
        Map<String, Double> lastKnownPrice = new ConcurrentHashMap<>();
        Map<String, Signal> pendingSignal = new ConcurrentHashMap<>();
        Map<String, String> currentDayForSymbol = new ConcurrentHashMap<>();

        for (TimelineEvent event : timeline) {
            if (shutdownRequested) {
                System.out.println("⚠️ Shutdown requested, stopping simulation...");
                break;
            }

            lastProcessedTimestamp = event.timestamp;  // сохраняем последнее время

            String symbol = event.symbol;
            double price = event.price;
            long timestamp = event.timestamp;
            String day = toLocalDateTime(timestamp).format(DAY_FORMATTER);

            lastKnownPrice.put(symbol, price);
            lastPrices.put(symbol, price);

            String currentDay = currentDayForSymbol.get(symbol);
            if (!day.equals(currentDay)) {
                currentDayForSymbol.put(symbol, day);
                // НЕ кладём null в Map
                if (event.signalForDay != null) {
                    pendingSignal.put(symbol, event.signalForDay);
                } else {
                    pendingSignal.remove(symbol);
                }
            }

            Position pos = openPositions.get(symbol);
            Signal todaysSignal = pendingSignal.get(symbol);

            // --- Вход по сигналу ---
            if (pos == null && todaysSignal != null && isEntryTime(timestamp)) {
                if (symbol == null) {
                    System.err.println("⚠️ ERROR: Cannot enter position - symbol is null at " + day);
                    continue;
                }

                BigDecimal size = getCurrentCapital().multiply(positionSizePercent);
                if (getCurrentCapital().compareTo(size) >= 0) {
                    if (shouldEnterLong(todaysSignal) && isTrendAllowed("LONG", getTrend(symbol, day))) {
                        executeLong(symbol, price, timestamp);
                        pendingSignal.remove(symbol);
                    } else if (shouldEnterShort(todaysSignal) && isTrendAllowed("SHORT", getTrend(symbol, day))) {
                        executeShort(symbol, price, timestamp);
                        pendingSignal.remove(symbol);
                    }
                }
                pos = openPositions.get(symbol);
            }

            // --- Проверка стоп-лосса и таймаута ---
            if (pos != null) {
                if (checkStopLoss(pos, price, timestamp)) {
                    continue;
                }
                if (maxHoldingDays > 0) {
                    long daysHeld = Duration.between(
                            toLocalDateTime(pos.openTimestamp),
                            toLocalDateTime(timestamp)
                    ).toDays();
                    if (daysHeld >= maxHoldingDays) {
                        closeByTimeout(pos, price, timestamp);
                        continue;
                    }
                }
            }

            // --- Выход по обратному сигналу ---
            if (pos != null && todaysSignal != null) {
                if (pos.type.equals("LONG") && shouldExitLong(todaysSignal)) {
                    closeLong(pos, price, timestamp);
                    pendingSignal.remove(symbol);
                } else if (pos.type.equals("SHORT") && shouldExitShort(todaysSignal)) {
                    closeShort(pos, price, timestamp);
                    pendingSignal.remove(symbol);
                }
            }

            minutesProcessed.incrementAndGet();
        }

        // Закрываем оставшиеся позиции
        closeAllPositions();

        // Добавляем итоговую статистику в лог
        appendSummary();

        // Закрываем лог отчёта
        closeOtchetLog();

        long duration = System.currentTimeMillis() - startTime;
        BigDecimal finalCapital = getCurrentCapital();

        System.out.println("✅ Симуляция завершена за " + duration + " ms");
        System.out.println("   Капитал: " + finalCapital.setScale(2, RoundingMode.HALF_UP) +
                " | Сделок: " + trades.size() + " | LONG: " + longSignals.get() + " | SHORT: " + shortSignals.get());
        System.out.println("📝 Полный лог сделок: " + tradeLogPath);
        System.out.println("📝 Лог отчёта: " + otchetLogPath);

        return new SimulationResult(
                strategyName,
                userId,
                initialCapital,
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

    /**
     * Упрощённая симуляция на дневных данных (без минут)
     * Вход/выход по сигналам на дневных свечах с РЕАЛЬНЫМИ ЦЕНАМИ
     */
    private SimulationResult simulateFromDailyData(
            Map<String, Map<String, Signal>> signalMap,
            String strategyName,
            String userId,
            Connection conn) {

        long startTime = System.currentTimeMillis();

        if (dataLoadService == null || conn == null) {
            System.err.println("⚠️ Невозможно загрузить цены: dataLoadService или conn = null");
            return createEmptyResult(strategyName, userId, startTime);
        }

        // 1. Загружаем реальные цены из daily_candles
        Set<String> symbols = signalMap.keySet();
        Map<String, Map<String, BigDecimal>> dailyPrices;

        try {
            dailyPrices = dataLoadService.loadDailyPrices(conn, symbols,
                    "2024-04-14", "2026-04-15");
            System.out.println("📊 Загружено цен для " + dailyPrices.size() + " символов");
        } catch (SQLException e) {
            System.err.println("❌ Ошибка загрузки дневных цен: " + e.getMessage());
            return createEmptyResult(strategyName, userId, startTime);
        }

        // 2. Собираем все сигналы с ценами
        List<DailySignalWithPrice> allSignals = new ArrayList<>();

        for (Map.Entry<String, Map<String, Signal>> symbolEntry : signalMap.entrySet()) {
            String symbol = symbolEntry.getKey();
            Map<String, BigDecimal> symbolPrices = dailyPrices.get(symbol);

            if (symbolPrices == null) {
                System.err.println("⚠️ Нет цен для символа: " + symbol);
                continue;
            }

            for (Map.Entry<String, Signal> dayEntry : symbolEntry.getValue().entrySet()) {
                String date = dayEntry.getKey();
                Signal signal = dayEntry.getValue();

                BigDecimal price = symbolPrices.get(date);
                if (price == null) continue;

                allSignals.add(new DailySignalWithPrice(symbol, date, signal, price));
            }
        }

        // 3. Сортируем по дате
        allSignals.sort(Comparator.comparing(ds -> ds.date));

        System.out.println("📊 Всего дневных сигналов: " + allSignals.size());

        // 4. Обрабатываем сигналы
        for (DailySignalWithPrice ds : allSignals) {
            String symbol = ds.symbol;
            Signal signal = ds.signal;
            BigDecimal price = ds.price;
            String date = ds.date;

            long timestamp = toTimestamp(LocalDateTime.parse(date + "T" +
                    (entryAtFirstMinute ? "10:00:00" : String.format("%02d:%02d:00", entryHour, entryMinute))));

            Position pos = openPositions.get(symbol);

            // Выход по сигналу
            if (pos != null) {
                boolean shouldExit = (pos.type.equals("LONG") && shouldExitLong(signal)) ||
                        (pos.type.equals("SHORT") && shouldExitShort(signal));

                if (shouldExit) {
                    BigDecimal profit = pos.type.equals("LONG") ?
                            pos.size.multiply(price.subtract(pos.entryPrice).divide(pos.entryPrice, 4, RoundingMode.HALF_UP)) :
                            pos.size.multiply(pos.entryPrice.subtract(price).divide(pos.entryPrice, 4, RoundingMode.HALF_UP));

                    BigDecimal commission = calculateCommission(pos.size);
                    updateCapital(pos.size.add(profit).subtract(commission));

                    long closeTimestamp = toTimestamp(LocalDateTime.parse(date + "T" + "18:00:00"));

                    trades.add(new Trade(pos.symbol, pos.type, pos.entryPrice, price, profit, "SIGNAL", pos.openTimestamp, closeTimestamp));
                    logTrade(pos, price, "SIGNAL", profit, closeTimestamp);
                    sendOtchetTradeClosed(pos, price, profit, "SIGNAL", toLocalDateTime(closeTimestamp));
                    sendOtchetPortfolioSnapshot(toLocalDateTime(closeTimestamp));

                    openPositions.remove(symbol);
                    continue;
                }
            }

            // Вход по сигналу
            if (pos == null) {
                if (shouldEnterLong(signal)) {
                    executeLongAtDay(symbol, price, timestamp);
                } else if (shouldEnterShort(signal)) {
                    executeShortAtDay(symbol, price, timestamp);
                }
            }
        }

        // 5. Закрываем все оставшиеся позиции
        closeAllPositionsAtEnd(dailyPrices);

        long duration = System.currentTimeMillis() - startTime;
        BigDecimal finalCapital = getCurrentCapital();

        appendSummary();
        closeOtchetLog();

        System.out.println("✅ Дневная симуляция завершена за " + duration + " ms");
        System.out.println("   Капитал: " + finalCapital.setScale(2, RoundingMode.HALF_UP) +
                " | Сделок: " + trades.size() + " | LONG: " + longSignals.get() + " | SHORT: " + shortSignals.get());

        return new SimulationResult(
                strategyName, userId, initialCapital, finalCapital,
                trades.size(), (int) longSignals.get(), (int) shortSignals.get(),
                (int) stopLossExecuted.get(), duration, tradeLogPath, otchetLogPath
        );
    }

    /**
     * Создаёт пустой результат при ошибке
     */
    private SimulationResult createEmptyResult(String strategyName, String userId, long startTime) {
        long duration = System.currentTimeMillis() - startTime;
        return new SimulationResult(
                strategyName, userId, initialCapital, initialCapital,
                0, 0, 0, 0, duration, tradeLogPath, otchetLogPath
        );
    }

    private boolean isEntryTime(long timestamp) {
        if (entryAtFirstMinute) return true;
        LocalDateTime time = toLocalDateTime(timestamp);
        return time.getHour() == entryHour && time.getMinute() == entryMinute;
    }

    // ========== ОПЕРАЦИИ С ПОЗИЦИЯМИ ==========

    private void executeLong(String symbol, double price, long timestamp) {
        BigDecimal bigPrice = BigDecimal.valueOf(price);
        BigDecimal size = getCurrentCapital().multiply(positionSizePercent);
        BigDecimal commission = calculateCommission(size);

        Position position = new Position(symbol, "LONG", bigPrice, size, timestamp);
        openPositions.put(symbol, position);

        updateCapital(size.negate().subtract(commission));
        longSignals.incrementAndGet();

        sendOtchetOpenPosition("LONG", symbol, bigPrice, size, toLocalDateTime(timestamp));
    }

    private void executeShort(String symbol, double price, long timestamp) {
        BigDecimal bigPrice = BigDecimal.valueOf(price);
        BigDecimal size = getCurrentCapital().multiply(positionSizePercent);
        BigDecimal commission = calculateCommission(size);

        Position position = new Position(symbol, "SHORT", bigPrice, size, timestamp);
        openPositions.put(symbol, position);

        updateCapital(size.negate().subtract(commission));
        shortSignals.incrementAndGet();

        sendOtchetOpenPosition("SHORT", symbol, bigPrice, size, toLocalDateTime(timestamp));
    }

    private boolean checkStopLoss(Position pos, double currentPrice, long timestamp) {
        BigDecimal price = BigDecimal.valueOf(currentPrice);
        BigDecimal sl = pos.type.equals("LONG") ?
                pos.entryPrice.multiply(BigDecimal.ONE.subtract(stopLossPercent)) :
                pos.entryPrice.multiply(BigDecimal.ONE.add(stopLossPercent));

        boolean shouldStop = (pos.type.equals("LONG") && price.compareTo(sl) <= 0) ||
                (pos.type.equals("SHORT") && price.compareTo(sl) >= 0);

        if (shouldStop) {
            BigDecimal loss = pos.type.equals("LONG") ?
                    pos.size.multiply(pos.entryPrice.subtract(price).divide(pos.entryPrice, 4, RoundingMode.HALF_UP)) :
                    pos.size.multiply(price.subtract(pos.entryPrice).divide(pos.entryPrice, 4, RoundingMode.HALF_UP));

            BigDecimal commission = calculateCommission(pos.size);
            BigDecimal capitalChange = pos.size.add(loss).subtract(commission);

            updateCapital(capitalChange);

            trades.add(new Trade(pos.symbol, pos.type, pos.entryPrice, price, loss, "STOP_LOSS", pos.openTimestamp, timestamp));
            logTrade(pos, price, "STOP_LOSS", loss, timestamp);
            sendOtchetTradeClosed(pos, price, loss, "STOP_LOSS", toLocalDateTime(timestamp));
            sendOtchetPortfolioSnapshot(toLocalDateTime(timestamp));

            openPositions.remove(pos.symbol);
            stopLossExecuted.incrementAndGet();
            return true;
        }
        return false;
    }

    private void closeByTimeout(Position pos, double currentPrice, long timestamp) {
        BigDecimal price = BigDecimal.valueOf(currentPrice);
        BigDecimal profit = pos.type.equals("LONG") ?
                pos.size.multiply(price.subtract(pos.entryPrice).divide(pos.entryPrice, 4, RoundingMode.HALF_UP)) :
                pos.size.multiply(pos.entryPrice.subtract(price).divide(pos.entryPrice, 4, RoundingMode.HALF_UP));

        BigDecimal commission = calculateCommission(pos.size);
        BigDecimal capitalChange = pos.size.add(profit).subtract(commission);

        updateCapital(capitalChange);

        trades.add(new Trade(pos.symbol, pos.type, pos.entryPrice, price, profit, "TIMEOUT", pos.openTimestamp, timestamp));
        logTrade(pos, price, "TIMEOUT", profit, timestamp);
        sendOtchetTradeClosed(pos, price, profit, "TIMEOUT", toLocalDateTime(timestamp));
        sendOtchetPortfolioSnapshot(toLocalDateTime(timestamp));

        openPositions.remove(pos.symbol);
    }

    private void closeLong(Position pos, double currentPrice, long timestamp) {
        BigDecimal price = BigDecimal.valueOf(currentPrice);
        BigDecimal profit = pos.size.multiply(price.subtract(pos.entryPrice).divide(pos.entryPrice, 4, RoundingMode.HALF_UP));
        BigDecimal commission = calculateCommission(pos.size);
        BigDecimal capitalChange = pos.size.add(profit).subtract(commission);

        updateCapital(capitalChange);

        trades.add(new Trade(pos.symbol, "LONG", pos.entryPrice, price, profit, "REVERSAL", pos.openTimestamp, timestamp));
        logTrade(pos, price, "REVERSAL", profit, timestamp);
        sendOtchetTradeClosed(pos, price, profit, "REVERSAL", toLocalDateTime(timestamp));
        sendOtchetPortfolioSnapshot(toLocalDateTime(timestamp));

        openPositions.remove(pos.symbol);
    }

    private void closeShort(Position pos, double currentPrice, long timestamp) {
        BigDecimal price = BigDecimal.valueOf(currentPrice);
        BigDecimal profit = pos.size.multiply(pos.entryPrice.subtract(price).divide(pos.entryPrice, 4, RoundingMode.HALF_UP));
        BigDecimal commission = calculateCommission(pos.size);
        BigDecimal capitalChange = pos.size.add(profit).subtract(commission);

        updateCapital(capitalChange);

        trades.add(new Trade(pos.symbol, "SHORT", pos.entryPrice, price, profit, "REVERSAL", pos.openTimestamp, timestamp));
        logTrade(pos, price, "REVERSAL", profit, timestamp);
        sendOtchetTradeClosed(pos, price, profit, "REVERSAL", toLocalDateTime(timestamp));
        sendOtchetPortfolioSnapshot(toLocalDateTime(timestamp));

        openPositions.remove(pos.symbol);
    }

    private void closeAllPositions() {
        List<String> symbols = new ArrayList<>(openPositions.keySet());

        // Находим максимальное время из всех обработанных минут
        long maxTimestamp = lastProcessedTimestamp;

        for (String symbol : symbols) {
            Position pos = openPositions.get(symbol);
            if (pos == null) continue;

            double lastPrice = lastPrices.getOrDefault(symbol, pos.entryPrice.doubleValue());

            // Используем реальное время последнего события, а не +1 минута
            long closeTimestamp = maxTimestamp;

            BigDecimal price = BigDecimal.valueOf(lastPrice);
            BigDecimal profit = pos.type.equals("LONG") ?
                    pos.size.multiply(price.subtract(pos.entryPrice).divide(pos.entryPrice, 4, RoundingMode.HALF_UP)) :
                    pos.size.multiply(pos.entryPrice.subtract(price).divide(pos.entryPrice, 4, RoundingMode.HALF_UP));

            BigDecimal commission = calculateCommission(pos.size);
            BigDecimal capitalChange = pos.size.add(profit).subtract(commission);

            updateCapital(capitalChange);

            trades.add(new Trade(pos.symbol, pos.type, pos.entryPrice, price, profit, "FORCED_CLOSE", pos.openTimestamp, closeTimestamp));
            logTrade(pos, price, "FORCED_CLOSE", profit, closeTimestamp);
            sendOtchetTradeClosed(pos, price, profit, "FORCED_CLOSE", toLocalDateTime(closeTimestamp));
            sendOtchetPortfolioSnapshot(toLocalDateTime(closeTimestamp));

            openPositions.remove(symbol);
        }
    }

    /**
     * Вход в LONG позицию по дневному сигналу
     */
    private void executeLongAtDay(String symbol, BigDecimal price, long timestamp) {
        BigDecimal size = getCurrentCapital().multiply(positionSizePercent);
        BigDecimal commission = calculateCommission(size);

        Position position = new Position(symbol, "LONG", price, size, timestamp);
        openPositions.put(symbol, position);

        updateCapital(size.negate().subtract(commission));
        longSignals.incrementAndGet();

        sendOtchetOpenPosition("LONG", symbol, price, size, toLocalDateTime(timestamp));
    }

    /**
     * Вход в SHORT позицию по дневному сигналу
     */
    private void executeShortAtDay(String symbol, BigDecimal price, long timestamp) {
        BigDecimal size = getCurrentCapital().multiply(positionSizePercent);
        BigDecimal commission = calculateCommission(size);

        Position position = new Position(symbol, "SHORT", price, size, timestamp);
        openPositions.put(symbol, position);

        updateCapital(size.negate().subtract(commission));
        shortSignals.incrementAndGet();

        sendOtchetOpenPosition("SHORT", symbol, price, size, toLocalDateTime(timestamp));
    }

    /**
     * Закрытие всех позиций в конце периода с реальными ценами
     */
    private void closeAllPositionsAtEnd(Map<String, Map<String, BigDecimal>> dailyPrices) {
        String endDate = "2026-04-15";
        for (String symbol : new ArrayList<>(openPositions.keySet())) {
            Position pos = openPositions.get(symbol);
            if (pos == null) continue;

            BigDecimal price = null;
            Map<String, BigDecimal> symbolPrices = dailyPrices.get(symbol);
            if (symbolPrices != null) {
                price = symbolPrices.get(endDate);
            }
            if (price == null) price = pos.entryPrice;

            long timestamp = toTimestamp(LocalDateTime.parse(endDate + "T" + "18:00:00"));

            BigDecimal profit = pos.type.equals("LONG") ?
                    pos.size.multiply(price.subtract(pos.entryPrice).divide(pos.entryPrice, 4, RoundingMode.HALF_UP)) :
                    pos.size.multiply(pos.entryPrice.subtract(price).divide(pos.entryPrice, 4, RoundingMode.HALF_UP));

            BigDecimal commission = calculateCommission(pos.size);
            updateCapital(pos.size.add(profit).subtract(commission));

            trades.add(new Trade(pos.symbol, pos.type, pos.entryPrice, price, profit, "FORCED_CLOSE", pos.openTimestamp, timestamp));
            logTrade(pos, price, "FORCED_CLOSE", profit, timestamp);
            sendOtchetTradeClosed(pos, price, profit, "FORCED_CLOSE", toLocalDateTime(timestamp));
            sendOtchetPortfolioSnapshot(toLocalDateTime(timestamp));

            openPositions.remove(symbol);
        }
    }

    // ========== ЛОГИРОВАНИЕ ==========

    private void initTradeLog(String strategyName) {
        synchronized (logLock) {
            try (PrintWriter w = new PrintWriter(new FileWriter(tradeLogPath, false))) {
                w.println("=".repeat(140));
                w.println("📈 " + strategyName.toUpperCase() + " - ДЕТАЛЬНЫЙ ЛОГ СДЕЛОК");
                w.println("   Начальный капитал: " + initialCapital.setScale(2, RoundingMode.HALF_UP));
                w.println("   Размер позиции: " + positionSizePercent.multiply(new BigDecimal("100")) + "%");
                w.println("   Стоп-лосс: " + stopLossPercent.multiply(new BigDecimal("100")) + "%");
                w.println("   Комиссия: " + (applyCommission ? "0.05%" : "выключена"));
                w.println("=".repeat(140));
                w.println(String.format("%-17s | %-17s | %-6s | %-10s | %12s | %12s | %8s | %12s | %-20s | %12s",
                        "ДАТА ВХОДА", "ДАТА ВЫХОДА", "ТИП", "СИМВОЛ", "ЦЕНА ВХОДА", "ЦЕНА ВЫХОДА", "P&L %", "P&L АБС", "ПРИЧИНА", "КАПИТАЛ"));
                w.println("-".repeat(140));
            } catch (Exception e) {
                System.err.println("⚠️ Ошибка при создании лога сделок: " + e.getMessage());
            }
        }
    }

    private void initOtchetLog(String strategyName) {
        synchronized (logLock) {
            try {
                this.otchetLogWriter = new PrintWriter(new FileWriter(otchetLogPath, false));
                otchetLogWriter.println("OTCHET LOG — " + strategyName + " — " + LocalDateTime.now());
                otchetLogWriter.println("=".repeat(120));
                otchetLogWriter.println("FORMAT: JSON events (OPEN_POSITION, TRADE_CLOSED, PORTFOLIO_SNAPSHOT)");
                otchetLogWriter.println("=".repeat(120));
                otchetLogWriter.flush();
            } catch (Exception e) {
                System.err.println("❌ Ошибка при создании лога отчета: " + e.getMessage());
            }
        }
    }

    private void sendOtchetEvent(Map<String, Object> event) {
        synchronized (logLock) {
            try {
                event.put("seq", otchetSeq.incrementAndGet());
                event.put("timestamp", LocalDateTime.now().toString());
                String json = objectMapper.writeValueAsString(event);
                if (otchetLogWriter != null) {
                    otchetLogWriter.println(json);
                    otchetLogWriter.flush();
                }
            } catch (Exception e) {
                System.err.println("❌ Ошибка сериализации события отчета: " + e.getMessage());
            }
        }
    }

    private void logTrade(Position pos, BigDecimal exitPrice, String reason, BigDecimal profit, long closeTimestamp) {
        synchronized (logLock) {
            if (tradeLogPath == null) return;
            try (PrintWriter w = new PrintWriter(new FileWriter(tradeLogPath, true))) {
                BigDecimal totalCost = pos.size.multiply(pos.entryPrice);
                BigDecimal profitPercent = totalCost.compareTo(BigDecimal.ZERO) == 0 ?
                        BigDecimal.ZERO :
                        profit.multiply(new BigDecimal("100")).divide(totalCost, 2, RoundingMode.HALF_UP);

                w.println(String.format("%-17s | %-17s | %-6s | %-10s | %12s | %12s | %+7.2f%% | %12s | %-20s | %12s",
                        toLocalDateTime(pos.openTimestamp).format(TRADE_TIME_FORMATTER),
                        toLocalDateTime(closeTimestamp).format(TRADE_TIME_FORMATTER),
                        pos.type,
                        pos.symbol,
                        pos.entryPrice.setScale(2, RoundingMode.HALF_UP),
                        exitPrice.setScale(2, RoundingMode.HALF_UP),
                        profitPercent,
                        profit.setScale(2, RoundingMode.HALF_UP),
                        reason,
                        getCurrentCapital().setScale(2, RoundingMode.HALF_UP)
                ));
            } catch (Exception ignored) {}
        }
    }

    private void appendSummary() {
        synchronized (logLock) {
            if (tradeLogPath == null) return;
            try (PrintWriter w = new PrintWriter(new FileWriter(tradeLogPath, true))) {
                BigDecimal finalCapital = getCurrentCapital();
                BigDecimal totalProfit = finalCapital.subtract(initialCapital);
                BigDecimal totalProfitPercent = totalProfit.divide(initialCapital, 6, RoundingMode.HALF_UP)
                        .multiply(new BigDecimal("100"));

                w.println("-".repeat(140));
                w.println("ИТОГОВАЯ СТАТИСТИКА:");
                w.println();
                w.printf("   Начальный капитал:    %s%n", initialCapital.setScale(2, RoundingMode.HALF_UP));
                w.printf("   Конечный капитал:     %s%n", finalCapital.setScale(2, RoundingMode.HALF_UP));
                w.printf("   Общая прибыль:        %s (%+.2f%%)%n",
                        totalProfit.setScale(2, RoundingMode.HALF_UP), totalProfitPercent);
                w.printf("   Максимальный капитал: %s%n", maxCapital.setScale(2, RoundingMode.HALF_UP));
                w.println();
                w.printf("   Всего сделок:         %d%n", trades.size());
                w.printf("   LONG сигналов:        %d%n", longSignals.get());
                w.printf("   SHORT сигналов:       %d%n", shortSignals.get());
                w.printf("   Стоп-лоссов:          %d%n", stopLossExecuted.get());

                if (!trades.isEmpty()) {
                    long wins = trades.stream().filter(t -> t.profit.compareTo(BigDecimal.ZERO) > 0).count();
                    long losses = trades.size() - wins;
                    BigDecimal totalWin = trades.stream()
                            .filter(t -> t.profit.compareTo(BigDecimal.ZERO) > 0)
                            .map(t -> t.profit)
                            .reduce(BigDecimal.ZERO, BigDecimal::add);
                    BigDecimal totalLoss = trades.stream()
                            .filter(t -> t.profit.compareTo(BigDecimal.ZERO) <= 0)
                            .map(t -> t.profit)
                            .reduce(BigDecimal.ZERO, BigDecimal::add);

                    w.println();
                    w.printf("   Прибыльных сделок:   %d (%.2f%%)%n", wins, (double) wins / trades.size() * 100);
                    w.printf("   Убыточных сделок:    %d (%.2f%%)%n", losses, (double) losses / trades.size() * 100);
                    w.printf("   Средняя прибыль:     %s%n", wins == 0 ? "0" : totalWin.divide(new BigDecimal(wins), 2, RoundingMode.HALF_UP));
                    w.printf("   Средний убыток:      %s%n", losses == 0 ? "0" : totalLoss.divide(new BigDecimal(losses), 2, RoundingMode.HALF_UP));
                }
                w.println("=".repeat(140));
            } catch (Exception ignored) {}
        }
    }

    private void closeOtchetLog() {
        synchronized (logLock) {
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

    // ========== ВСПОМОГАТЕЛЬНЫЕ МЕТОДЫ ==========

    private BigDecimal calculateStockCapital() {
        BigDecimal stockCapital = BigDecimal.ZERO;
        for (Map.Entry<String, Position> entry : openPositions.entrySet()) {
            Position pos = entry.getValue();
            double currentPrice = lastPrices.getOrDefault(pos.symbol, pos.entryPrice.doubleValue());
            BigDecimal currentPriceBD = BigDecimal.valueOf(currentPrice);
            if (pos.type.equals("LONG")) {
                stockCapital = stockCapital.add(pos.size.multiply(
                        currentPriceBD.divide(pos.entryPrice, 6, RoundingMode.HALF_UP)));
            } else {
                stockCapital = stockCapital.add(pos.size.multiply(
                        BigDecimal.valueOf(2).subtract(
                                currentPriceBD.divide(pos.entryPrice, 6, RoundingMode.HALF_UP))));
            }
        }
        return stockCapital;
    }

    private void sendOtchetOpenPosition(String positionType, String symbol, BigDecimal entryPrice,
                                        BigDecimal positionSize, LocalDateTime openTime) {
        Map<String, Object> event = new LinkedHashMap<>();
        event.put("type", "OPEN_POSITION");
        event.put("marketDate", openTime.format(DAY_FORMATTER));
        event.put("marketTime", openTime.format(TRADE_TIME_FORMATTER));
        event.put("symbol", symbol);
        event.put("positionType", positionType);
        event.put("entryPrice", entryPrice.setScale(2, RoundingMode.HALF_UP));
        event.put("positionSize", positionSize.setScale(2, RoundingMode.HALF_UP));

        BigDecimal stockCapital = calculateStockCapital();
        BigDecimal totalCapital = getCurrentCapital().add(stockCapital);

        event.put("freeCapital", getCurrentCapital().setScale(2, RoundingMode.HALF_UP));
        event.put("stockCapital", stockCapital.setScale(2, RoundingMode.HALF_UP));
        event.put("totalCapital", totalCapital.setScale(2, RoundingMode.HALF_UP));
        event.put("openPositionsCount", openPositions.size());
        sendOtchetEvent(event);
    }

    private void sendOtchetTradeClosed(Position pos, BigDecimal exitPrice, BigDecimal profit,
                                       String closeReason, LocalDateTime exitTime) {
        BigDecimal totalCost = pos.size.multiply(pos.entryPrice);
        BigDecimal profitPercent = totalCost.compareTo(BigDecimal.ZERO) == 0 ?
                BigDecimal.ZERO :
                profit.multiply(new BigDecimal("100")).divide(totalCost, 2, RoundingMode.HALF_UP);

        BigDecimal totalPnl = getCurrentCapital().subtract(initialCapital);
        BigDecimal totalPnlPercent = totalPnl.divide(initialCapital, 6, RoundingMode.HALF_UP)
                .multiply(new BigDecimal("100"));

        Map<String, Object> event = new LinkedHashMap<>();
        event.put("type", "TRADE_CLOSED");
        event.put("tradeId", UUID.randomUUID().toString().substring(0, 8));
        event.put("marketDate", exitTime.format(DAY_FORMATTER));
        event.put("marketTime", exitTime.format(TRADE_TIME_FORMATTER));
        event.put("symbol", pos.symbol);
        event.put("positionType", pos.type);
        event.put("entryPrice", pos.entryPrice.setScale(2, RoundingMode.HALF_UP));
        event.put("exitPrice", exitPrice.setScale(2, RoundingMode.HALF_UP));
        event.put("profit", profit.setScale(2, RoundingMode.HALF_UP));
        event.put("profitPercent", profitPercent.setScale(2, RoundingMode.HALF_UP));
        event.put("closeReason", closeReason);
        event.put("entryTime", toLocalDateTime(pos.openTimestamp).format(TRADE_TIME_FORMATTER));
        event.put("exitTime", exitTime.format(TRADE_TIME_FORMATTER));
        event.put("currentCapital", getCurrentCapital().setScale(2, RoundingMode.HALF_UP));
        event.put("totalPnl", totalPnl.setScale(2, RoundingMode.HALF_UP));
        event.put("totalPnlPercent", totalPnlPercent.setScale(2, RoundingMode.HALF_UP));
        event.put("totalTrades", trades.size());
        sendOtchetEvent(event);
    }

    private void sendOtchetPortfolioSnapshot(LocalDateTime time) {
        BigDecimal stockCapital = calculateStockCapital();
        BigDecimal totalCapital = getCurrentCapital().add(stockCapital);
        BigDecimal totalPnl = totalCapital.subtract(initialCapital);
        BigDecimal totalPnlPercent = totalPnl.divide(initialCapital, 6, RoundingMode.HALF_UP)
                .multiply(new BigDecimal("100"));

        String today = time.format(DAY_FORMATTER);
        BigDecimal dayPnl = BigDecimal.ZERO;

        synchronized (dayTrackingLock) {
            if (today.equals(currentMarketDay)) {
                dayPnl = totalCapital.subtract(dayStartCapital);
            } else {
                currentMarketDay = today;
                dayStartCapital = totalCapital;
            }
        }

        Map<String, Object> event = new LinkedHashMap<>();
        event.put("type", "PORTFOLIO_SNAPSHOT");
        event.put("marketDate", today);
        event.put("marketTime", time.format(TRADE_TIME_FORMATTER));
        event.put("freeCapital", getCurrentCapital().setScale(2, RoundingMode.HALF_UP));
        event.put("stockCapital", stockCapital.setScale(2, RoundingMode.HALF_UP));
        event.put("totalCapital", totalCapital.setScale(2, RoundingMode.HALF_UP));
        event.put("openPositionsCount", openPositions.size());
        event.put("dayPnl", dayPnl.setScale(2, RoundingMode.HALF_UP));
        event.put("totalPnl", totalPnl.setScale(2, RoundingMode.HALF_UP));
        event.put("totalPnlPercent", totalPnlPercent.setScale(2, RoundingMode.HALF_UP));
        sendOtchetEvent(event);
    }

    // ========== ВНУТРЕННИЕ КЛАССЫ ==========

    private static class TimelineEvent {
        final long timestamp;
        final String symbol;
        final double price;
        final Signal signalForDay;

        TimelineEvent(long timestamp, String symbol, double price, Signal signalForDay) {
            this.timestamp = timestamp;
            this.symbol = symbol;
            this.price = price;
            this.signalForDay = signalForDay;
        }
    }

    private static class Position {
        final String symbol;
        final String type;
        final BigDecimal entryPrice;
        final BigDecimal size;
        final long openTimestamp;

        Position(String s, String t, BigDecimal p, BigDecimal sz, long ot) {
            symbol = s;
            type = t;
            entryPrice = p;
            size = sz;
            openTimestamp = ot;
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

        Trade(String s, String t, BigDecimal e, BigDecimal x, BigDecimal p, String r, long ot, long ct) {
            symbol = s;
            type = t;
            entryPrice = e;
            exitPrice = x;
            profit = p;
            reason = r;
            openTimestamp = ot;
            closeTimestamp = ct;
        }
    }

    /**
     * Вспомогательный класс для дневных сигналов с ценой
     */
    private static class DailySignalWithPrice {
        final String symbol;
        final String date;
        final Signal signal;
        final BigDecimal price;

        DailySignalWithPrice(String symbol, String date, Signal signal, BigDecimal price) {
            this.symbol = symbol;
            this.date = date;
            this.signal = signal;
            this.price = price;
        }
    }

    // ========== МЕТОДЫ СТРАТЕГИЙ ==========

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

    private String getTrend(String symbol, String date) {
        return "NEUTRAL";
    }

    private boolean isTrendAllowed(String direction, String trend) {
        if (!trendFilterEnabled) return true;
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

    @SuppressWarnings("unchecked")
    private void parseConfig(Map<String, Object> config) {
        if (config == null) {
            config = Collections.emptyMap();
        }

        // ========== СНАЧАЛА ЧИТАЕМ initial_capital ИЗ КОРНЯ КОНФИГА ==========
        BigDecimal capitalFromRoot = null;
        if (config.containsKey("initial_capital")) {
            Object ic = config.get("initial_capital");
            if (ic instanceof Number) {
                capitalFromRoot = new BigDecimal(ic.toString());
            } else if (ic instanceof String) {
                capitalFromRoot = new BigDecimal((String) ic);
            } else if (ic instanceof BigDecimal) {
                capitalFromRoot = (BigDecimal) ic;
            }
            System.out.println("📊 initial_capital из корня: " + capitalFromRoot);
        }
        // ===================================================================

        // money_management
        Map<String, Object> mm = (Map<String, Object>) config.get("money_management");
        if (mm == null) mm = Collections.emptyMap();

        // Приоритет: initial_capital из корня > money_management > дефолт 1_000_000
        if (capitalFromRoot != null) {
            initialCapital = capitalFromRoot;
        } else {
            initialCapital = new BigDecimal(mm.getOrDefault("initial_capital", 1000000).toString());
        }
        currentCapital = initialCapital;
        maxCapital = initialCapital;

        System.out.println("💰 Капитал установлен: " + initialCapital);

        positionSizePercent = new BigDecimal(mm.getOrDefault("position_size_percent", 5.0).toString())
                .divide(new BigDecimal("100"), 4, RoundingMode.HALF_UP);
        stopLossPercent = new BigDecimal(mm.getOrDefault("stop_loss_percent", 5.0).toString())
                .divide(new BigDecimal("100"), 4, RoundingMode.HALF_UP);
        applyCommission = (boolean) mm.getOrDefault("apply_commission", false);
        maxHoldingDays = Integer.parseInt(mm.getOrDefault("max_holding_days", 0).toString());

        // entry
        Map<String, Object> entry = (Map<String, Object>) config.get("entry");
        if (entry == null) entry = Collections.emptyMap();
        entryAtFirstMinute = (boolean) entry.getOrDefault("entry_at_first_minute", true);
        entryHour = Integer.parseInt(entry.getOrDefault("entry_hour", 10).toString());
        entryMinute = Integer.parseInt(entry.getOrDefault("entry_minute", 0).toString());

        // signal_priority
        Map<String, Object> sp = (Map<String, Object>) config.get("signal_priority");
        if (sp == null) sp = Collections.emptyMap();
        signalPriorityFirst = (String) sp.getOrDefault("first", "oscelytor");
        signalPrioritySecond = (String) sp.getOrDefault("second", "none");
        signalPriorityThird = (String) sp.getOrDefault("third", "none");

        // trend_filter
        Map<String, Object> tf = (Map<String, Object>) config.get("trend_filter");
        if (tf == null) tf = Collections.emptyMap();
        trendFilterEnabled = (boolean) tf.getOrDefault("enabled", false);
        bullishRule = (String) tf.getOrDefault("bullish", "LONG_ONLY");
        bearishRule = (String) tf.getOrDefault("bearish", "SHORT_ONLY");
        neutralRule = (String) tf.getOrDefault("neutral", "BOTH");
    }
}