package com.example.Univers.simulation;

import com.example.Univers.model.SimulationResult;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.datatype.jsr310.JavaTimeModule;
import com.example.Univers.model.Signal;

import java.io.File;
import java.io.FileWriter;
import java.io.PrintWriter;
import java.math.BigDecimal;
import java.math.RoundingMode;
import java.time.Duration;
import java.time.LocalDateTime;
import java.time.format.DateTimeFormatter;
import java.util.*;
import java.util.concurrent.atomic.AtomicLong;

/**
 * MEUniversal v8.0 — симуляция торговли с готовыми сигналами из ClickHouse
 */
public class MEUniversal {

    private final ObjectMapper objectMapper = new ObjectMapper()
            .registerModule(new JavaTimeModule());

    private static final DateTimeFormatter DAY_FORMATTER = DateTimeFormatter.ofPattern("yyyy-MM-dd");
    private static final DateTimeFormatter TRADE_TIME_FORMATTER = DateTimeFormatter.ofPattern("yyyy-MM-dd HH:mm");

    // Параметры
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

    // Состояние
    private final List<Trade> trades = new ArrayList<>();
    private final Map<String, Position> openPositions = new HashMap<>();
    private final Map<String, BigDecimal> lastPrices = new HashMap<>();
    private final AtomicLong minutesProcessed = new AtomicLong(0);
    private final AtomicLong longSignals = new AtomicLong(0);
    private final AtomicLong shortSignals = new AtomicLong(0);
    private final AtomicLong stopLossExecuted = new AtomicLong(0);

    // Пути к логам
    private String tradeLogPath;
    private String otchetLogPath;
    private PrintWriter otchetLogWriter;
    private final AtomicLong otchetSeq = new AtomicLong(0);

    private BigDecimal dayStartCapital = BigDecimal.ZERO;
    private String currentMarketDay = null;

    /**
     * Расчёт комиссии
     */
    private BigDecimal calculateCommission(BigDecimal amount) {
        if (!applyCommission) return BigDecimal.ZERO;
        return amount.multiply(COMMISSION_RATE).setScale(2, RoundingMode.HALF_UP);
    }

    /**
     * Новая версия симуляции — с готовыми сигналами из ClickHouse
     */
    /**
     * Симуляция с глобальным временным таймлайном (как в реальной жизни)
     * Смешивает минутки всех инструментов и обрабатывает их в хронологическом порядке
     */
    public SimulationResult simulateFromData(
            Map<String, List<MinuteCandle>> minuteData,
            Map<String, Map<String, Signal>> signalMap,
            String strategyName,
            Map<String, Object> meConfig,
            String userId) {

        // ========== СБРОС ПЕРЕД НОВОЙ СИМУЛЯЦИЕЙ ==========
        trades.clear();
        openPositions.clear();
        lastPrices.clear();
        minutesProcessed.set(0);
        longSignals.set(0);
        shortSignals.set(0);
        stopLossExecuted.set(0);
        otchetSeq.set(0);
        currentMarketDay = null;
        dayStartCapital = BigDecimal.ZERO;

        parseConfig(meConfig);

        // Создаём директорию для логов
        String logDir = "logs/" + userId;
        new File(logDir).mkdirs();

        // Лог сделок
        tradeLogPath = logDir + "/" + strategyName + "_trades.txt";
        initTradeLog(strategyName);

        // Лог отчёта
        otchetLogPath = logDir + "/otchet_" + strategyName + ".log";
        initOtchetLog(strategyName);

        // Инициализация капитала
        dayStartCapital = initialCapital;

        System.out.println("📈 ========== ME: " + strategyName.toUpperCase() + " СИМУЛЯЦИЯ v9.0 (GLOBAL TIMELINE) ==========");
        System.out.println("💰 Капитал: " + initialCapital);
        System.out.println("📊 Позиция: " + positionSizePercent.multiply(new BigDecimal("100")) + "%");
        System.out.println("🛑 Стоп-лосс: " + stopLossPercent.multiply(new BigDecimal("100")) + "%");
        System.out.println("📋 Комиссия: " + (applyCommission ? "0.05%" : "выключена"));
        System.out.println("🎯 Приоритет: " + signalPriorityFirst + " → " + signalPrioritySecond + " → " + signalPriorityThird);
        System.out.println("📝 Лог сделок: " + tradeLogPath);
        System.out.println("📝 Лог отчёта: " + otchetLogPath);

        long startTime = System.currentTimeMillis();

        // ========== 1. СОБИРАЕМ ВСЕ МИНУТКИ В ЕДИНЫЙ ТАЙМЛАЙН ==========
        List<TimelineEvent> timeline = new ArrayList<>();

        for (Map.Entry<String, List<MinuteCandle>> entry : minuteData.entrySet()) {
            String symbol = entry.getKey();
            Map<String, Signal> daySignals = signalMap.getOrDefault(symbol, Collections.emptyMap());

            for (MinuteCandle candle : entry.getValue()) {
                String day = candle.time.format(DAY_FORMATTER);
                Signal signalForDay = daySignals.get(day);

                timeline.add(new TimelineEvent(
                        candle.time,
                        symbol,
                        candle.price,
                        signalForDay
                ));
            }
        }

        // Сортируем по времени
        timeline.sort((a, b) -> a.time.compareTo(b.time));

        System.out.println("📊 Всего событий в таймлайне: " + timeline.size());

        // ========== 2. ОБРАБАТЫВАЕМ ПО ГЛОБАЛЬНОМУ ВРЕМЕНИ ==========
        Map<String, BigDecimal> lastKnownPrice = new HashMap<>();
        Map<String, Signal> pendingSignal = new HashMap<>();
        Map<String, String> currentDayForSymbol = new HashMap<>();

        for (TimelineEvent event : timeline) {
            String symbol = event.symbol;
            BigDecimal price = event.price;
            LocalDateTime time = event.time;
            String day = time.format(DAY_FORMATTER);

            lastKnownPrice.put(symbol, price);
            lastPrices.put(symbol, price);

            String currentDay = currentDayForSymbol.get(symbol);
            if (!day.equals(currentDay)) {
                currentDayForSymbol.put(symbol, day);
                pendingSignal.put(symbol, event.signalForDay);
            }

            Position pos = openPositions.get(symbol);
            Signal todaysSignal = pendingSignal.get(symbol);

            // --- Вход по сигналу ---
            if (pos == null && todaysSignal != null && isEntryTime(time)) {
                BigDecimal size = currentCapital.multiply(positionSizePercent);
                if (currentCapital.compareTo(size) >= 0) {
                    if (shouldEnterLong(todaysSignal) && isTrendAllowed("LONG", getTrend(symbol, day))) {
                        executeLong(symbol, price, "SIGNAL", time);
                        pendingSignal.put(symbol, null);
                    } else if (shouldEnterShort(todaysSignal) && isTrendAllowed("SHORT", getTrend(symbol, day))) {
                        executeShort(symbol, price, "SIGNAL", time);
                        pendingSignal.put(symbol, null);
                    }
                }
                pos = openPositions.get(symbol);
            }

            // --- Проверка стоп-лосса и таймаута ---
            if (pos != null) {
                if (checkStopLoss(pos, price, time)) {
                    continue;
                }
                if (maxHoldingDays > 0) {
                    long daysHeld = Duration.between(pos.openTime, time).toDays();
                    if (daysHeld >= maxHoldingDays) {
                        closeByTimeout(pos, price, time);
                        continue;
                    }
                }
            }

            // --- Выход по обратному сигналу ---
            if (pos != null && todaysSignal != null) {
                if (pos.type.equals("LONG") && shouldExitLong(todaysSignal)) {
                    closeLong(pos, price, "REVERSAL", time);
                    pendingSignal.put(symbol, null);
                } else if (pos.type.equals("SHORT") && shouldExitShort(todaysSignal)) {
                    closeShort(pos, price, "REVERSAL", time);
                    pendingSignal.put(symbol, null);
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

        System.out.println("✅ Симуляция завершена за " + duration + " ms");
        System.out.println("   Капитал: " + currentCapital.setScale(2, RoundingMode.HALF_UP) +
                " | Сделок: " + trades.size() + " | LONG: " + longSignals.get() + " | SHORT: " + shortSignals.get());
        System.out.println("📝 Полный лог сделок: " + tradeLogPath);
        System.out.println("📝 Лог отчёта: " + otchetLogPath);

        // Возвращаем результат для кеширования
        return new SimulationResult(
                strategyName,
                userId,
                initialCapital,
                currentCapital,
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
     * Вспомогательный класс для событий таймлайна
     */
    private static class TimelineEvent {
        final LocalDateTime time;
        final String symbol;
        final BigDecimal price;
        final Signal signalForDay;

        TimelineEvent(LocalDateTime time, String symbol, BigDecimal price, Signal signalForDay) {
            this.time = time;
            this.symbol = symbol;
            this.price = price;
            this.signalForDay = signalForDay;
        }
    }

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

    private boolean isEntryTime(LocalDateTime time) {
        if (entryAtFirstMinute) return true;
        return time.getHour() == entryHour && time.getMinute() == entryMinute;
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

    private boolean checkStopLoss(Position pos, BigDecimal price, LocalDateTime time) {
        BigDecimal sl = pos.type.equals("LONG") ?
                pos.entryPrice.multiply(BigDecimal.ONE.subtract(stopLossPercent)) :
                pos.entryPrice.multiply(BigDecimal.ONE.add(stopLossPercent));
        if ((pos.type.equals("LONG") && price.compareTo(sl) <= 0) || (pos.type.equals("SHORT") && price.compareTo(sl) >= 0)) {
            BigDecimal loss = pos.type.equals("LONG") ?
                    pos.size.multiply(pos.entryPrice.subtract(price).divide(pos.entryPrice, 4, RoundingMode.HALF_UP)) :
                    pos.size.multiply(price.subtract(pos.entryPrice).divide(pos.entryPrice, 4, RoundingMode.HALF_UP));
            BigDecimal commission = calculateCommission(pos.size);
            currentCapital = currentCapital.add(pos.size).add(loss).subtract(commission);
            trades.add(new Trade(pos.symbol, pos.type, pos.entryPrice, price, loss, "STOP_LOSS", pos.openTime, time));
            logTrade(pos, price, "STOP_LOSS", loss, time);
            sendOtchetTradeClosed(pos, price, loss, "STOP_LOSS", time);
            sendOtchetPortfolioSnapshot(time);
            openPositions.remove(pos.symbol);
            stopLossExecuted.incrementAndGet();
            return true;
        }
        return false;
    }

    private void closeByTimeout(Position pos, BigDecimal price, LocalDateTime time) {
        BigDecimal profit = pos.type.equals("LONG") ?
                pos.size.multiply(price.subtract(pos.entryPrice).divide(pos.entryPrice, 4, RoundingMode.HALF_UP)) :
                pos.size.multiply(pos.entryPrice.subtract(price).divide(pos.entryPrice, 4, RoundingMode.HALF_UP));
        BigDecimal commission = calculateCommission(pos.size);
        currentCapital = currentCapital.add(pos.size).add(profit).subtract(commission);
        trades.add(new Trade(pos.symbol, pos.type, pos.entryPrice, price, profit, "TIMEOUT", pos.openTime, time));
        logTrade(pos, price, "TIMEOUT", profit, time);
        sendOtchetTradeClosed(pos, price, profit, "TIMEOUT", time);
        sendOtchetPortfolioSnapshot(time);
        openPositions.remove(pos.symbol);
    }

    private void executeLong(String symbol, BigDecimal price, String source, LocalDateTime time) {
        BigDecimal size = currentCapital.multiply(positionSizePercent);
        BigDecimal commission = calculateCommission(size);
        openPositions.put(symbol, new Position(symbol, "LONG", price, size, time));
        currentCapital = currentCapital.subtract(size).subtract(commission);
        longSignals.incrementAndGet();
        sendOtchetOpenPosition("LONG", symbol, price, size, time);
    }

    private void executeShort(String symbol, BigDecimal price, String source, LocalDateTime time) {
        BigDecimal size = currentCapital.multiply(positionSizePercent);
        BigDecimal commission = calculateCommission(size);
        openPositions.put(symbol, new Position(symbol, "SHORT", price, size, time));
        currentCapital = currentCapital.subtract(size).subtract(commission);
        shortSignals.incrementAndGet();
        sendOtchetOpenPosition("SHORT", symbol, price, size, time);
    }

    private void closeLong(Position pos, BigDecimal price, String reason, LocalDateTime time) {
        BigDecimal profit = pos.size.multiply(price.subtract(pos.entryPrice).divide(pos.entryPrice, 4, RoundingMode.HALF_UP));
        BigDecimal commission = calculateCommission(pos.size);
        currentCapital = currentCapital.add(pos.size).add(profit).subtract(commission);
        trades.add(new Trade(pos.symbol, "LONG", pos.entryPrice, price, profit, reason, pos.openTime, time));
        logTrade(pos, price, reason, profit, time);
        sendOtchetTradeClosed(pos, price, profit, reason, time);
        sendOtchetPortfolioSnapshot(time);
        openPositions.remove(pos.symbol);
    }

    private void closeShort(Position pos, BigDecimal price, String reason, LocalDateTime time) {
        BigDecimal profit = pos.size.multiply(pos.entryPrice.subtract(price).divide(pos.entryPrice, 4, RoundingMode.HALF_UP));
        BigDecimal commission = calculateCommission(pos.size);
        currentCapital = currentCapital.add(pos.size).add(profit).subtract(commission);
        trades.add(new Trade(pos.symbol, "SHORT", pos.entryPrice, price, profit, reason, pos.openTime, time));
        logTrade(pos, price, reason, profit, time);
        sendOtchetTradeClosed(pos, price, profit, reason, time);
        sendOtchetPortfolioSnapshot(time);
        openPositions.remove(pos.symbol);
    }

    private void closeAllPositions() {
        for (Position pos : new ArrayList<>(openPositions.values())) {
            BigDecimal fp = lastPrices.getOrDefault(pos.symbol, pos.entryPrice);
            LocalDateTime closeTime = pos.openTime.plusMinutes(1);
            BigDecimal profit = pos.type.equals("LONG") ?
                    pos.size.multiply(fp.subtract(pos.entryPrice).divide(pos.entryPrice, 4, RoundingMode.HALF_UP)) :
                    pos.size.multiply(pos.entryPrice.subtract(fp).divide(pos.entryPrice, 4, RoundingMode.HALF_UP));
            BigDecimal commission = calculateCommission(pos.size);
            currentCapital = currentCapital.add(pos.size).add(profit).subtract(commission);
            trades.add(new Trade(pos.symbol, pos.type, pos.entryPrice, fp, profit, "FORCED_CLOSE", pos.openTime, closeTime));
            logTrade(pos, fp, "FORCED_CLOSE", profit, closeTime);
            sendOtchetTradeClosed(pos, fp, profit, "FORCED_CLOSE", closeTime);
            sendOtchetPortfolioSnapshot(closeTime);
        }
        openPositions.clear();
        if (currentCapital.compareTo(maxCapital) > 0) maxCapital = currentCapital;
    }

    // ===================================================================
    // ЛОГИРОВАНИЕ
    // ===================================================================

    private void initTradeLog(String strategyName) {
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

    private void initOtchetLog(String strategyName) {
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

    private synchronized void sendOtchetEvent(Map<String, Object> event) {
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
        BigDecimal totalCapital = currentCapital.add(stockCapital);
        event.put("freeCapital", currentCapital.setScale(2, RoundingMode.HALF_UP));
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
        BigDecimal totalPnl = currentCapital.subtract(initialCapital);
        BigDecimal totalPnlPercent = totalPnl.divide(initialCapital, 6, RoundingMode.HALF_UP).multiply(new BigDecimal("100"));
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
        event.put("entryTime", pos.openTime.format(TRADE_TIME_FORMATTER));
        event.put("exitTime", exitTime.format(TRADE_TIME_FORMATTER));
        event.put("currentCapital", currentCapital.setScale(2, RoundingMode.HALF_UP));
        event.put("totalPnl", totalPnl.setScale(2, RoundingMode.HALF_UP));
        event.put("totalPnlPercent", totalPnlPercent.setScale(2, RoundingMode.HALF_UP));
        event.put("totalTrades", trades.size());
        sendOtchetEvent(event);
    }

    private void sendOtchetPortfolioSnapshot(LocalDateTime time) {
        BigDecimal stockCapital = calculateStockCapital();
        BigDecimal totalCapital = currentCapital.add(stockCapital);
        BigDecimal totalPnl = totalCapital.subtract(initialCapital);
        BigDecimal totalPnlPercent = totalPnl.divide(initialCapital, 6, RoundingMode.HALF_UP).multiply(new BigDecimal("100"));
        String today = time.format(DAY_FORMATTER);
        BigDecimal dayPnl = BigDecimal.ZERO;
        if (today.equals(currentMarketDay)) {
            dayPnl = totalCapital.subtract(dayStartCapital);
        } else {
            currentMarketDay = today;
            dayStartCapital = totalCapital;
        }
        Map<String, Object> event = new LinkedHashMap<>();
        event.put("type", "PORTFOLIO_SNAPSHOT");
        event.put("marketDate", today);
        event.put("marketTime", time.format(TRADE_TIME_FORMATTER));
        event.put("freeCapital", currentCapital.setScale(2, RoundingMode.HALF_UP));
        event.put("stockCapital", stockCapital.setScale(2, RoundingMode.HALF_UP));
        event.put("totalCapital", totalCapital.setScale(2, RoundingMode.HALF_UP));
        event.put("openPositionsCount", openPositions.size());
        event.put("dayPnl", dayPnl.setScale(2, RoundingMode.HALF_UP));
        event.put("totalPnl", totalPnl.setScale(2, RoundingMode.HALF_UP));
        event.put("totalPnlPercent", totalPnlPercent.setScale(2, RoundingMode.HALF_UP));
        sendOtchetEvent(event);
    }

    private BigDecimal calculateStockCapital() {
        BigDecimal stockCapital = BigDecimal.ZERO;
        for (Position pos : openPositions.values()) {
            BigDecimal currentPrice = lastPrices.getOrDefault(pos.symbol, pos.entryPrice);
            if (pos.type.equals("LONG")) {
                stockCapital = stockCapital.add(pos.size.multiply(
                        currentPrice.divide(pos.entryPrice, 6, RoundingMode.HALF_UP)));
            } else {
                stockCapital = stockCapital.add(pos.size.multiply(
                        BigDecimal.valueOf(2).subtract(
                                currentPrice.divide(pos.entryPrice, 6, RoundingMode.HALF_UP))));
            }
        }
        return stockCapital;
    }

    private void closeOtchetLog() {
        if (otchetLogWriter != null) {
            otchetLogWriter.println();
            otchetLogWriter.println("=".repeat(120));
            otchetLogWriter.println("OTCHET LOG CLOSED — " + LocalDateTime.now());
            otchetLogWriter.println("Total events: " + otchetSeq.get());
            otchetLogWriter.close();
        }
        System.out.println("📤 Отчет сохранен: " + otchetLogPath + " (" + otchetSeq.get() + " событий)");
    }

    private synchronized void logTrade(Position pos, BigDecimal exitPrice, String reason, BigDecimal profit, LocalDateTime closeTime) {
        if (tradeLogPath == null) return;
        try (PrintWriter w = new PrintWriter(new FileWriter(tradeLogPath, false))) {
            BigDecimal totalCost = pos.size.multiply(pos.entryPrice);
            BigDecimal profitPercent = totalCost.compareTo(BigDecimal.ZERO) == 0 ?
                    BigDecimal.ZERO :
                    profit.multiply(new BigDecimal("100")).divide(totalCost, 2, RoundingMode.HALF_UP);
            w.println(String.format("%-17s | %-17s | %-6s | %-10s | %12s | %12s | %+7.2f%% | %12s | %-20s | %12s",
                    pos.openTime.format(TRADE_TIME_FORMATTER),
                    closeTime.format(TRADE_TIME_FORMATTER),
                    pos.type,
                    pos.symbol,
                    pos.entryPrice.setScale(2, RoundingMode.HALF_UP),
                    exitPrice.setScale(2, RoundingMode.HALF_UP),
                    profitPercent,
                    profit.setScale(2, RoundingMode.HALF_UP),
                    reason,
                    currentCapital.setScale(2, RoundingMode.HALF_UP)));
        } catch (Exception ignored) {}
    }

    private void appendSummary() {
        if (tradeLogPath == null) return;
        try (PrintWriter w = new PrintWriter(new FileWriter(tradeLogPath, false))) {
            w.println("-".repeat(140));
            w.println("ИТОГОВАЯ СТАТИСТИКА:");
            w.println();
            BigDecimal totalProfit = currentCapital.subtract(initialCapital);
            BigDecimal totalProfitPercent = totalProfit.divide(initialCapital, 6, RoundingMode.HALF_UP)
                    .multiply(new BigDecimal("100"));
            w.printf("   Начальный капитал:    %s%n", initialCapital.setScale(2, RoundingMode.HALF_UP));
            w.printf("   Конечный капитал:     %s%n", currentCapital.setScale(2, RoundingMode.HALF_UP));
            w.printf("   Общая прибыль:        %s (%+.2f%%)%n",
                    totalProfit.setScale(2, RoundingMode.HALF_UP), totalProfitPercent);
            w.printf("   Максимальный капитал: %s%n", maxCapital.setScale(2, RoundingMode.HALF_UP));
            w.println();
            w.printf("   Всего сделок:         %d%n", trades.size());
            w.printf("   LONG сигналов:        %d%n", longSignals.get());
            w.printf("   SHORT сигналов:       %d%n", shortSignals.get());
            w.printf("   Стоп-лоссов:          %d%n", stopLossExecuted.get());
            if (!trades.isEmpty()) {
                long wins = 0;
                BigDecimal totalWin = BigDecimal.ZERO;
                long losses = 0;
                BigDecimal totalLoss = BigDecimal.ZERO;
                for (Trade t : trades) {
                    if (t.profit.compareTo(BigDecimal.ZERO) > 0) {
                        wins++;
                        totalWin = totalWin.add(t.profit);
                    } else {
                        losses++;
                        totalLoss = totalLoss.add(t.profit);
                    }
                }
                w.println();
                w.printf("   Прибыльных сделок:   %d (%.2f%%)%n", wins, trades.isEmpty() ? 0 : (double) wins / trades.size() * 100);
                w.printf("   Убыточных сделок:    %d (%.2f%%)%n", losses, trades.isEmpty() ? 0 : (double) losses / trades.size() * 100);
                w.printf("   Средняя прибыль:     %s%n", wins == 0 ? "0" : totalWin.divide(new BigDecimal(wins), 2, RoundingMode.HALF_UP));
                w.printf("   Средний убыток:      %s%n", losses == 0 ? "0" : totalLoss.divide(new BigDecimal(losses), 2, RoundingMode.HALF_UP));
            }
            w.println("=".repeat(140));
        } catch (Exception ignored) {}
    }

    @SuppressWarnings("unchecked")
    private void parseConfig(Map<String, Object> config) {
        Map<String, Object> mm = (Map<String, Object>) config.getOrDefault("money_management", Collections.emptyMap());
        initialCapital = new BigDecimal(mm.getOrDefault("initial_capital", 1000000).toString());
        currentCapital = initialCapital;
        maxCapital = initialCapital;
        positionSizePercent = new BigDecimal(mm.getOrDefault("position_size_percent", 5.0).toString()).divide(new BigDecimal("100"), 4, RoundingMode.HALF_UP);
        stopLossPercent = new BigDecimal(mm.getOrDefault("stop_loss_percent", 5.0).toString()).divide(new BigDecimal("100"), 4, RoundingMode.HALF_UP);

        // Читаем флаг комиссии
        applyCommission = (boolean) mm.getOrDefault("apply_commission", false);

        maxHoldingDays = Integer.parseInt(mm.getOrDefault("max_holding_days", 0).toString());
        Map<String, Object> entry = (Map<String, Object>) config.getOrDefault("entry", Collections.emptyMap());
        entryAtFirstMinute = (boolean) entry.getOrDefault("entry_at_first_minute", true);
        entryHour = Integer.parseInt(entry.getOrDefault("entry_hour", 10).toString());
        entryMinute = Integer.parseInt(entry.getOrDefault("entry_minute", 0).toString());
        Map<String, Object> sp = (Map<String, Object>) config.getOrDefault("signal_priority", Collections.emptyMap());
        signalPriorityFirst = (String) sp.getOrDefault("first", "lc");
        signalPrioritySecond = (String) sp.getOrDefault("second", "oscelytor");
        signalPriorityThird = (String) sp.getOrDefault("third", "trend");
        Map<String, Object> tf = (Map<String, Object>) config.getOrDefault("trend_filter", Collections.emptyMap());
        trendFilterEnabled = (boolean) tf.getOrDefault("enabled", false);
        bullishRule = (String) tf.getOrDefault("bullish", "LONG_ONLY");
        bearishRule = (String) tf.getOrDefault("bearish", "SHORT_ONLY");
        neutralRule = (String) tf.getOrDefault("neutral", "BOTH");
    }

    private String formatNumber(long n) {
        return String.format("%,d", n);
    }

    // ==================== ВНУТРЕННИЕ КЛАССЫ ====================

    public static class MinuteCandle {
        public String symbol;
        public BigDecimal price;
        public LocalDateTime time;
        public MinuteCandle(String symbol, double price, LocalDateTime time) {
            this.symbol = symbol;
            this.price = BigDecimal.valueOf(price);
            this.time = time;
        }
    }

    private static class Position {
        String symbol, type;
        BigDecimal entryPrice, size;
        LocalDateTime openTime;
        Position(String s, String t, BigDecimal p, BigDecimal sz, LocalDateTime ot) {
            symbol = s; type = t; entryPrice = p; size = sz; openTime = ot;
        }
    }

    private static class Trade {
        String symbol, type, reason;
        BigDecimal entryPrice, exitPrice, profit;
        LocalDateTime openTime, closeTime;
        Trade(String s, String t, BigDecimal e, BigDecimal x, BigDecimal p, String r, LocalDateTime ot, LocalDateTime ct) {
            symbol = s; type = t; entryPrice = e; exitPrice = x; profit = p; reason = r; openTime = ot; closeTime = ct;
        }
    }
}