package com.example.quote_service.kafka.MACD;

import com.example.quote_service.services.UniversalTradeLogger;
import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.databind.SerializationFeature;
import com.fasterxml.jackson.datatype.jsr310.JavaTimeModule;
import org.apache.kafka.clients.consumer.ConsumerConfig;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.clients.consumer.ConsumerRecords;
import org.apache.kafka.clients.consumer.KafkaConsumer;
import org.apache.kafka.common.serialization.StringDeserializer;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.stereotype.Component;

import jakarta.annotation.PostConstruct;
import jakarta.annotation.PreDestroy;
import java.math.BigDecimal;
import java.math.RoundingMode;
import java.time.Duration;
import java.time.LocalDate;
import java.time.LocalDateTime;
import java.time.format.DateTimeFormatter;
import java.util.*;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.atomic.AtomicLong;

/**
 * MEMACDv3 — Минутный исполнитель MACD
 *
 * ГИБРИДНЫЙ ПОДХОД:
 * - double для индикаторов и сравнений цен (быстро, без аллокаций)
 * - BigDecimal для капитала, размера позиций, прибыли (точно до копейки)
 * - DateTimeFormatter в константе
 * - UniversalTradeLogger для логирования
 */
//@Component
public class MEMACDv3 {

    private static final Logger log = LoggerFactory.getLogger(MEMACDv3.class);

    private static final DateTimeFormatter FMT = DateTimeFormatter.ofPattern("yyyy-MM-dd HH:mm:ss");

    // НАСТРОЙКИ СТРАТЕГИИ
    private static final boolean ENABLE_DIVERGENCE_SIGNALS = true;
    private static final boolean ENABLE_CROSSOVER_SIGNALS = true;
    private static final boolean FILTER_BY_WEEKLY_TREND = true;
    private static final boolean ENTRY_AT_FIRST_MINUTE = true;

    // Деньги — BigDecimal для точности
    private static final BigDecimal INITIAL_CAPITAL = new BigDecimal("1000000.00");
    private static final BigDecimal POSITION_SIZE_PERCENT = new BigDecimal("0.05");
    private static final BigDecimal STOP_LOSS_PERCENT = new BigDecimal("0.05");
    private static final BigDecimal ONE_HUNDRED = new BigDecimal("100");
    private static final int BD_SCALE = 2; // копейки

    private static final double STOP_LOSS_LONG_MULT =
            1.0 - STOP_LOSS_PERCENT.doubleValue();    // 0.95
    private static final double STOP_LOSS_SHORT_MULT =
            1.0 + STOP_LOSS_PERCENT.doubleValue();    // 1.05

    // Торговые константы — double для скорости сравнений
    private static final int MAX_HOLDING_DAYS = 0;

    // KAFKA
    private static final String QUOTES_SORTED_TOPIC = "quotes_sorted";
    private static final String LEVELS_TOPIC = "LCMACDv2";

    @Value("${spring.kafka.bootstrap-servers:localhost:9092}")
    private String bootstrapServers;

    private final ObjectMapper objectMapper = new ObjectMapper()
            .registerModule(new JavaTimeModule())
            .disable(SerializationFeature.WRITE_DATES_AS_TIMESTAMPS);

    private final Map<String, Map<String, MacdLevel>> levelsStore = new ConcurrentHashMap<>();

    // Капитал — BigDecimal
    private BigDecimal currentCapital = INITIAL_CAPITAL;
    private BigDecimal maxCapital = INITIAL_CAPITAL;
    private BigDecimal minCapital = INITIAL_CAPITAL;

    private final List<Trade> trades = Collections.synchronizedList(new ArrayList<>());
    private final Map<String, Position> openPositions = new ConcurrentHashMap<>();

    // Кэш последних цен (double — для сравнений)
    private final Map<String, Double> lastPrices = new ConcurrentHashMap<>();

    private final AtomicLong minutesProcessed = new AtomicLong(0);
    private final AtomicLong divergenceSignals = new AtomicLong(0);
    private final AtomicLong crossoverSignals = new AtomicLong(0);
    private final AtomicLong stopLossExecuted = new AtomicLong(0);
    private final AtomicLong minutesSkippedNoLevels = new AtomicLong(0);

    private LocalDateTime startTime;
    private LocalDateTime lastProcessedMinute;
    private boolean isBankrupt = false;
    private String bankruptcyDate = "";

    private final UniversalTradeLogger tradeLogger = new UniversalTradeLogger(
            "MACD v3",
            "logs/macd_v3_trades.txt",
            5000
    );

    @PostConstruct
    public void init() {
        startTime = LocalDateTime.now();
        tradeLogger.init(log);

        log.info("⚡ ========== ME: MACD СТРАТЕГИЯ v3.0 (гибрид double/BD) ==========");
        log.info("📅 Started at: {}", startTime.format(FMT));
        log.info("📋 Quotes: {} | Levels: {}", QUOTES_SORTED_TOPIC, LEVELS_TOPIC);
        log.info("💰 Капитал: {} | Позиция: {}% | Стоп: {}%",
                UniversalTradeLogger.formatMoney(INITIAL_CAPITAL.doubleValue()),
                POSITION_SIZE_PERCENT.multiply(ONE_HUNDRED).intValue(),
                STOP_LOSS_PERCENT.multiply(ONE_HUNDRED).intValue());
        log.info("💾 Тип: double (индикаторы) + BigDecimal (деньги)");

        runSimulation();
    }

    private void runSimulation() {
        try {
            loadLevels();
            log.info("   ✅ Загружено уровней для {} символов", levelsStore.size());
            processMinutesFromSortedTopic();
        } catch (Exception e) {
            log.error("Ошибка в симуляции: {}", e.getMessage(), e);
        } finally {
            shutdown();
        }
    }

    // ==================== ЗАГРУЗКА УРОВНЕЙ ====================

    private void loadLevels() {
        Properties props = new Properties();
        props.put(ConsumerConfig.BOOTSTRAP_SERVERS_CONFIG, bootstrapServers);
        props.put(ConsumerConfig.GROUP_ID_CONFIG, "macd-v3-loader-" + System.currentTimeMillis());
        props.put(ConsumerConfig.KEY_DESERIALIZER_CLASS_CONFIG, StringDeserializer.class.getName());
        props.put(ConsumerConfig.VALUE_DESERIALIZER_CLASS_CONFIG, StringDeserializer.class.getName());
        props.put(ConsumerConfig.AUTO_OFFSET_RESET_CONFIG, "earliest");
        props.put(ConsumerConfig.ENABLE_AUTO_COMMIT_CONFIG, "false");

        int loaded = 0;
        try (KafkaConsumer<String, String> consumer = new KafkaConsumer<>(props)) {
            consumer.subscribe(Collections.singletonList(LEVELS_TOPIC));
            int empty = 0;
            while (empty < 10) {
                ConsumerRecords<String, String> records = consumer.poll(Duration.ofSeconds(2));
                if (records.isEmpty()) { empty++; continue; }
                empty = 0;
                for (ConsumerRecord<String, String> r : records) {
                    try {
                        JsonNode n = objectMapper.readTree(r.value());
                        MacdLevel lv = new MacdLevel();
                        lv.date = n.get("date").asText();
                        lv.macdLine = n.get("macd_line").asDouble();
                        lv.signalLine = n.get("signal_line").asDouble();
                        lv.histogram = n.get("histogram").asDouble();
                        lv.close = n.get("close").asDouble();
                        lv.weeklyTrend = n.has("weekly_trend") ? n.get("weekly_trend").asText() : "NEUTRAL";
                        lv.divergence = n.has("divergence") ? n.get("divergence").asText() : "NONE";
                        levelsStore.computeIfAbsent(n.get("symbol").asText(), k -> new HashMap<>()).put(lv.date, lv);
                        loaded++;
                    } catch (Exception ignored) {}
                }
            }
        }
        log.info("   ✅ Загружено {} уровней", String.format("%,d", loaded));
    }

    // ==================== ОБРАБОТКА МИНУТ ====================

    private void processMinutesFromSortedTopic() {
        Properties props = new Properties();
        props.put(ConsumerConfig.BOOTSTRAP_SERVERS_CONFIG, bootstrapServers);
        props.put(ConsumerConfig.GROUP_ID_CONFIG, "me-macd-v3-" + System.currentTimeMillis());
        props.put(ConsumerConfig.KEY_DESERIALIZER_CLASS_CONFIG, StringDeserializer.class.getName());
        props.put(ConsumerConfig.VALUE_DESERIALIZER_CLASS_CONFIG, StringDeserializer.class.getName());
        props.put(ConsumerConfig.AUTO_OFFSET_RESET_CONFIG, "earliest");
        props.put(ConsumerConfig.ENABLE_AUTO_COMMIT_CONFIG, "true");
        props.put(ConsumerConfig.FETCH_MAX_BYTES_CONFIG, "52428800");

        long startProcessTime = System.currentTimeMillis();
        long lastLogTime = startProcessTime;

        try (KafkaConsumer<String, String> consumer = new KafkaConsumer<>(props)) {
            consumer.subscribe(Collections.singletonList(QUOTES_SORTED_TOPIC));
            log.info("   ✅ Подписан на {}, начинаем...", QUOTES_SORTED_TOPIC);

            while (true) {
                ConsumerRecords<String, String> records = consumer.poll(Duration.ofMillis(100));
                if (records.isEmpty()) {
                    if (System.currentTimeMillis() - lastLogTime > 5000 && minutesProcessed.get() > 0) break;
                    continue;
                }
                for (ConsumerRecord<String, String> record : records) {
                    processMinute(record.value());
                    minutesProcessed.incrementAndGet();
                }
                lastLogTime = System.currentTimeMillis();
                logProgress();
            }

            log.info("✅ Обработано {} минут за {} сек",
                    String.format("%,d", minutesProcessed.get()),
                    (System.currentTimeMillis() - startProcessTime) / 1000);
        }
    }

    private void logProgress() {
        int winRate = trades.isEmpty() ? 0 :
                (int) (trades.stream().filter(t -> t.profitBd.compareTo(BigDecimal.ZERO) > 0).count() * 100 / trades.size());

        BigDecimal frozenCapital = BigDecimal.ZERO;
        for (Position p : openPositions.values()) {
            frozenCapital = frozenCapital.add(p.sizeBd);
        }

        tradeLogger.logProgress(minutesProcessed.get(), currentCapital.doubleValue(),
                frozenCapital.doubleValue(), trades.size(), winRate);
    }

    private void processMinute(String minuteJson) {
        try {
            JsonNode candle = objectMapper.readTree(minuteJson);

            String symbol = candle.has("symbol") ? candle.get("symbol").asText() : null;
            if (symbol == null || !candle.has("close")) return;

            double currentPrice = candle.get("close").asDouble();
            String beginStr = candle.has("begin") ? candle.get("begin").asText() : null;
            if (beginStr == null) return;

            lastPrices.put(symbol, currentPrice);

            LocalDateTime candleTime = LocalDateTime.parse(beginStr, FMT);
            lastProcessedMinute = candleTime;
            String currentDateStr = candleTime.toLocalDate().toString();

            Map<String, MacdLevel> symbolLevels = levelsStore.get(symbol);
            if (symbolLevels == null || symbolLevels.isEmpty()) {
                minutesSkippedNoLevels.incrementAndGet();
                return;
            }

            MacdLevel yesterdayLevel = null;
            for (int offset = 1; offset <= 5; offset++) {
                yesterdayLevel = symbolLevels.get(candleTime.toLocalDate().minusDays(offset).toString());
                if (yesterdayLevel != null) break;
            }
            if (yesterdayLevel == null) {
                minutesSkippedNoLevels.incrementAndGet();
                return;
            }

            Position position = openPositions.get(symbol);

            // Стоп-лосс и таймаут (сравнение цен — double)
            if (position != null) {
                if (checkStopLoss(position, currentPrice, candleTime)) return;
                if (MAX_HOLDING_DAYS > 0 &&
                        Duration.between(position.openTime, candleTime).toDays() >= MAX_HOLDING_DAYS) {
                    closeByTimeout(position, currentPrice, candleTime);
                    return;
                }
            }

            // Вход
            if (position == null) {
                boolean isEntryTime = !ENTRY_AT_FIRST_MINUTE ||
                        (candleTime.getHour() == 10 && candleTime.getMinute() == 0);
                if (isEntryTime) {
                    BigDecimal posSize = getPositionSize();
                    if (currentCapital.compareTo(posSize) >= 0) {   // ← BigDecimal.compareTo
                        if (ENABLE_DIVERGENCE_SIGNALS && "BULLISH".equals(yesterdayLevel.divergence)) {
                            if (!FILTER_BY_WEEKLY_TREND || "BULLISH".equals(yesterdayLevel.weeklyTrend)) {
                                executeLong(symbol, currentPrice, candleTime, posSize, "DIVERGENCE_BULLISH");
                                divergenceSignals.incrementAndGet();
                                return;
                            }
                        }
                        if (ENABLE_DIVERGENCE_SIGNALS && "BEARISH".equals(yesterdayLevel.divergence)) {
                            if (!FILTER_BY_WEEKLY_TREND || "BEARISH".equals(yesterdayLevel.weeklyTrend)) {
                                executeShort(symbol, currentPrice, candleTime, posSize, "DIVERGENCE_BEARISH");
                                divergenceSignals.incrementAndGet();
                                return;
                            }
                        }
                        if (ENABLE_CROSSOVER_SIGNALS) {
                            MacdLevel prevLevel = symbolLevels.get(candleTime.toLocalDate().minusDays(2).toString());
                            if (prevLevel != null) {
                                if (prevLevel.macdLine <= prevLevel.signalLine && yesterdayLevel.macdLine > yesterdayLevel.signalLine) {
                                    if (!FILTER_BY_WEEKLY_TREND || "BULLISH".equals(yesterdayLevel.weeklyTrend)) {
                                        executeLong(symbol, currentPrice, candleTime, posSize, "CROSSOVER_BULLISH");
                                        crossoverSignals.incrementAndGet();
                                        return;
                                    }
                                }
                                if (prevLevel.macdLine >= prevLevel.signalLine && yesterdayLevel.macdLine < yesterdayLevel.signalLine) {
                                    if (!FILTER_BY_WEEKLY_TREND || "BEARISH".equals(yesterdayLevel.weeklyTrend)) {
                                        executeShort(symbol, currentPrice, candleTime, posSize, "CROSSOVER_BEARISH");
                                        crossoverSignals.incrementAndGet();
                                        return;
                                    }
                                }
                            }
                        }
                    }
                }
            }

            // Выход
            if (position != null && ENABLE_CROSSOVER_SIGNALS) {
                MacdLevel todayLevel = symbolLevels.get(currentDateStr);
                MacdLevel prevDayLevel = symbolLevels.get(candleTime.toLocalDate().minusDays(1).toString());
                if (todayLevel != null && prevDayLevel != null) {
                    if (position.type.equals("LONG") &&
                            prevDayLevel.macdLine >= prevDayLevel.signalLine &&
                            todayLevel.macdLine < todayLevel.signalLine) {
                        closeLong(position, currentPrice, candleTime);
                        return;
                    }
                    if (position.type.equals("SHORT") &&
                            prevDayLevel.macdLine <= prevDayLevel.signalLine &&
                            todayLevel.macdLine > todayLevel.signalLine) {
                        closeShort(position, currentPrice, candleTime);
                        return;
                    }
                }
            }
        } catch (Exception e) {
            log.debug("Error processing minute: {}", e.getMessage());
        }
    }

    // ==================== ТОРГОВЫЕ ОПЕРАЦИИ (деньги — BigDecimal) ====================

    private BigDecimal getPositionSize() {
        return currentCapital.multiply(POSITION_SIZE_PERCENT).setScale(BD_SCALE, RoundingMode.HALF_UP);
    }

    private boolean checkStopLoss(Position position, double currentPrice, LocalDateTime time) {
        if (position.type.equals("LONG")) {
            double stopPrice = position.entryPrice * STOP_LOSS_LONG_MULT;
            if (currentPrice <= stopPrice) {
                BigDecimal entry = BigDecimal.valueOf(position.entryPrice);
                BigDecimal exit = BigDecimal.valueOf(currentPrice);
                BigDecimal lossPercent = entry.subtract(exit).divide(entry, 4, RoundingMode.HALF_UP);
                BigDecimal lossAmount = position.sizeBd.multiply(lossPercent).setScale(BD_SCALE, RoundingMode.HALF_UP);

                currentCapital = currentCapital.add(position.sizeBd).add(lossAmount);
                recordTrade(position.symbol, "LONG", position.entryPrice, currentPrice,
                        lossAmount,                          // ← BigDecimal
                        time.toLocalDate().toString(),
                        position.sizeBd,                     // ← BigDecimal
                        position.openTime, time, "STOP_LOSS");
                openPositions.remove(position.symbol);
                updateCapitalStats();
                stopLossExecuted.incrementAndGet();
                return true;
            }
        } else {
            double stopPrice = position.entryPrice * STOP_LOSS_SHORT_MULT;
            if (currentPrice >= stopPrice) {
                BigDecimal entry = BigDecimal.valueOf(position.entryPrice);
                BigDecimal exit = BigDecimal.valueOf(currentPrice);
                BigDecimal lossPercent = exit.subtract(entry).divide(entry, 4, RoundingMode.HALF_UP);
                BigDecimal lossAmount = position.sizeBd.multiply(lossPercent).setScale(BD_SCALE, RoundingMode.HALF_UP);

                currentCapital = currentCapital.add(position.sizeBd).add(lossAmount);
                recordTrade(position.symbol, "SHORT", position.entryPrice, currentPrice,
                        lossAmount,                          // ← BigDecimal
                        time.toLocalDate().toString(),
                        position.sizeBd,                     // ← BigDecimal
                        position.openTime, time, "STOP_LOSS");
                openPositions.remove(position.symbol);
                updateCapitalStats();
                stopLossExecuted.incrementAndGet();
                return true;
            }
        }
        return false;
    }

    private void closeByTimeout(Position position, double currentPrice, LocalDateTime time) {
        BigDecimal entry = BigDecimal.valueOf(position.entryPrice);
        BigDecimal exit = BigDecimal.valueOf(currentPrice);
        BigDecimal profitPercent;
        if (position.type.equals("LONG")) {
            profitPercent = exit.subtract(entry).divide(entry, 4, RoundingMode.HALF_UP);
        } else {
            profitPercent = entry.subtract(exit).divide(entry, 4, RoundingMode.HALF_UP);
        }
        BigDecimal profitAmount = position.sizeBd.multiply(profitPercent).setScale(BD_SCALE, RoundingMode.HALF_UP);

        currentCapital = currentCapital.add(position.sizeBd).add(profitAmount);
        recordTrade(position.symbol, position.type, position.entryPrice, currentPrice,
                profitAmount,                          // ← BigDecimal
                time.toLocalDate().toString(),
                position.sizeBd,                       // ← BigDecimal
                position.openTime, time, "TIMEOUT");
        openPositions.remove(position.symbol);
        updateCapitalStats();
    }

    private void executeLong(String symbol, double price, LocalDateTime time, BigDecimal size, String signal) {
        openPositions.put(symbol, new Position(symbol, "LONG", price, size, time));
        currentCapital = currentCapital.subtract(size);
        updateCapitalStats();
    }

    private void executeShort(String symbol, double price, LocalDateTime time, BigDecimal size, String signal) {
        openPositions.put(symbol, new Position(symbol, "SHORT", price, size, time));
        currentCapital = currentCapital.subtract(size);
        updateCapitalStats();
    }

    private void closeLong(Position position, double price, LocalDateTime time) {
        BigDecimal entry = BigDecimal.valueOf(position.entryPrice);
        BigDecimal exit = BigDecimal.valueOf(price);
        BigDecimal profitPercent = exit.subtract(entry).divide(entry, 4, RoundingMode.HALF_UP);
        BigDecimal profitAmount = position.sizeBd.multiply(profitPercent).setScale(BD_SCALE, RoundingMode.HALF_UP);

        currentCapital = currentCapital.add(position.sizeBd).add(profitAmount);
        recordTrade(position.symbol, "LONG", position.entryPrice, price,
                profitAmount,                          // ← BigDecimal
                time.toLocalDate().toString(),
                position.sizeBd,                       // ← BigDecimal
                position.openTime, time, "EXIT");
        openPositions.remove(position.symbol);
        updateCapitalStats();
    }

    private void closeShort(Position position, double price, LocalDateTime time) {
        BigDecimal entry = BigDecimal.valueOf(position.entryPrice);
        BigDecimal exit = BigDecimal.valueOf(price);
        BigDecimal profitPercent = entry.subtract(exit).divide(entry, 4, RoundingMode.HALF_UP);
        BigDecimal profitAmount = position.sizeBd.multiply(profitPercent).setScale(BD_SCALE, RoundingMode.HALF_UP);

        currentCapital = currentCapital.add(position.sizeBd).add(profitAmount);
        recordTrade(position.symbol, "SHORT", position.entryPrice, price,
                profitAmount,                          // ← BigDecimal, без .doubleValue()
                time.toLocalDate().toString(),
                position.sizeBd,                       // ← BigDecimal, без .doubleValue()
                position.openTime, time, "EXIT");
        openPositions.remove(position.symbol);
        updateCapitalStats();
    }

    private void recordTrade(String symbol, String type, double entryPrice, double exitPrice,
                             BigDecimal profit, String date, BigDecimal size,  // ← BigDecimal
                             LocalDateTime buyTime, LocalDateTime sellTime, String reason) {
        Trade trade = new Trade();
        trade.id = trades.size() + 1;
        trade.symbol = symbol;
        trade.type = type;
        trade.entryPrice = entryPrice;
        trade.exitPrice = exitPrice;
        trade.profitBd = profit.setScale(BD_SCALE, RoundingMode.HALF_UP);  // ← уже BigDecimal
        trade.date = date;
        trade.sizeBd = size.setScale(BD_SCALE, RoundingMode.HALF_UP);      // ← уже BigDecimal
        trade.buyTime = buyTime;
        trade.sellTime = sellTime;
        trade.reason = reason;
        trades.add(trade);

        tradeLogger.logTrade(trade.id, trade.symbol, trade.type, trade.reason,
                trade.entryPrice, trade.exitPrice, trade.profitBd.doubleValue(),
                trade.date, trade.sizeBd.doubleValue(), trade.buyTime, trade.sellTime);
    }

    private void updateCapitalStats() {
        if (currentCapital.compareTo(maxCapital) > 0) maxCapital = currentCapital;
        if (currentCapital.compareTo(minCapital) < 0) minCapital = currentCapital;
        if (currentCapital.compareTo(BigDecimal.ZERO) <= 0 && !isBankrupt) {
            isBankrupt = true;
            bankruptcyDate = lastProcessedMinute != null ? lastProcessedMinute.toLocalDate().toString() : "UNKNOWN";
            log.error("💀 БАНКРОТСТВО {}! Капитал = 0", bankruptcyDate);
        }
    }

    // ==================== ЗАКРЫТИЕ ПОЗИЦИЙ ====================

    private void closeAllPositions() {
        if (openPositions.isEmpty()) return;

        BigDecimal totalInvested = BigDecimal.ZERO;
        BigDecimal totalCurrentValue = BigDecimal.ZERO;
        LocalDateTime now = LocalDateTime.now();

        for (Map.Entry<String, Position> entry : openPositions.entrySet()) {
            Position position = entry.getValue();
            totalInvested = totalInvested.add(position.sizeBd);

            Double lastPrice = lastPrices.get(position.symbol);
            if (lastPrice == null) lastPrice = position.entryPrice;

            BigDecimal entryBd = BigDecimal.valueOf(position.entryPrice);
            BigDecimal exitBd = BigDecimal.valueOf(lastPrice);
            BigDecimal profitPercent;
            if (position.type.equals("LONG")) {
                profitPercent = exitBd.subtract(entryBd).divide(entryBd, 4, RoundingMode.HALF_UP);
            } else {
                profitPercent = entryBd.subtract(exitBd).divide(entryBd, 4, RoundingMode.HALF_UP);
            }
            BigDecimal currentValue = position.sizeBd.multiply(BigDecimal.ONE.add(profitPercent))
                    .setScale(BD_SCALE, RoundingMode.HALF_UP);
            totalCurrentValue = totalCurrentValue.add(currentValue);

            BigDecimal profit = currentValue.subtract(position.sizeBd);
            currentCapital = currentCapital.add(position.sizeBd).add(profit);

            recordTrade(position.symbol, position.type, position.entryPrice, lastPrice,
                    profit,                              // ← BigDecimal
                    now.toLocalDate().toString(),
                    position.sizeBd,                     // ← BigDecimal
                    position.openTime, now,
                    "FORCED_CLOSE");
        }

        openPositions.clear();
        updateCapitalStats();
    }

    // ==================== ЗАВЕРШЕНИЕ ====================

    @PreDestroy
    public void shutdown() {
        log.info("🛑 Завершение работы MEMACD v3.0...");

        BigDecimal freeCapitalBeforeClose = currentCapital;
        BigDecimal frozenBeforeClose = BigDecimal.ZERO;
        BigDecimal unrealizedPnl = BigDecimal.ZERO;

        for (Position p : openPositions.values()) {
            frozenBeforeClose = frozenBeforeClose.add(p.sizeBd);
            Double lastPrice = lastPrices.get(p.symbol);
            if (lastPrice != null) {
                BigDecimal entry = BigDecimal.valueOf(p.entryPrice);
                BigDecimal exit = BigDecimal.valueOf(lastPrice);
                BigDecimal pnlPercent;
                if (p.type.equals("LONG")) {
                    pnlPercent = exit.subtract(entry).divide(entry, 4, RoundingMode.HALF_UP);
                } else {
                    pnlPercent = entry.subtract(exit).divide(entry, 4, RoundingMode.HALF_UP);
                }
                BigDecimal pnl = p.sizeBd.multiply(pnlPercent).setScale(BD_SCALE, RoundingMode.HALF_UP);
                unrealizedPnl = unrealizedPnl.add(pnl);
            }
        }

        if (!openPositions.isEmpty()) {
            log.info("🔒 Закрытие {} открытых позиций...", openPositions.size());
            closeAllPositions();
        }

        BigDecimal finalCapital = currentCapital;
        BigDecimal totalProfit = finalCapital.subtract(INITIAL_CAPITAL);
        BigDecimal profitPercent = totalProfit.multiply(ONE_HUNDRED)
                .divide(INITIAL_CAPITAL, 1, RoundingMode.HALF_UP);

        int winRate = trades.isEmpty() ? 0 :
                (int) (trades.stream().filter(t -> t.profitBd.compareTo(BigDecimal.ZERO) > 0).count() * 100 / trades.size());

        tradeLogger.printReport(startTime, minutesProcessed.get(),
                finalCapital.doubleValue(), INITIAL_CAPITAL.doubleValue(),
                frozenBeforeClose.add(unrealizedPnl).doubleValue(),  // тек. стоимость позиций
                trades.size(), winRate,
                divergenceSignals.get(), crossoverSignals.get());
    }

    // ==================== ВНУТРЕННИЕ КЛАССЫ ====================

    private static class MacdLevel {
        String date;
        double macdLine;
        double signalLine;
        double histogram;
        double close;
        String weeklyTrend;
        String divergence;
    }

    private static class Position {
        final String symbol;
        final String type;
        final double entryPrice;    // ← double для быстрых сравнений
        final BigDecimal sizeBd;    // ← BigDecimal для точных денег
        final LocalDateTime openTime;

        Position(String s, String t, double p, BigDecimal sz, LocalDateTime ot) {
            symbol = s; type = t; entryPrice = p; sizeBd = sz; openTime = ot;
        }
    }

    private static class Trade {
        int id;
        String symbol;
        String type;
        double entryPrice;
        double exitPrice;
        BigDecimal profitBd;    // ← BigDecimal
        String date;
        BigDecimal sizeBd;      // ← BigDecimal
        LocalDateTime buyTime;
        LocalDateTime sellTime;
        String reason;
    }
}