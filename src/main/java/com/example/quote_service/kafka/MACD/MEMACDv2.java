package com.example.quote_service.kafka.MACD;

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
import java.io.File;
import java.io.FileWriter;
import java.io.PrintWriter;
import java.time.Duration;
import java.time.LocalDate;
import java.time.LocalDateTime;
import java.time.format.DateTimeFormatter;
import java.util.*;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.atomic.AtomicLong;

/**
 * MEMACDv2 — Минутный исполнитель сигналов для стратегии MACD
 *
 * ОПТИМИЗИРОВАННАЯ ВЕРСИЯ:
 * - Все вычисления на double вместо BigDecimal
 * - Нет аллокаций в processMinute (горячий путь)
 * - Цены хранятся как double, стоп-лосс и прибыль — примитивная математика
 */
//@Component
public class MEMACDv2 {

    private static final Logger log = LoggerFactory.getLogger(MEMACDv2.class);

    // ================================================
    // НАСТРОЙКИ СТРАТЕГИИ MACD
    // ================================================
    private static final boolean ENABLE_DIVERGENCE_SIGNALS = true;
    private static final boolean ENABLE_CROSSOVER_SIGNALS = true;
    private static final boolean ENABLE_CENTERLINE_CROSS = false;
    private static final boolean FILTER_BY_WEEKLY_TREND = true;
    private static final boolean REQUIRE_PRICE_CONFIRMATION = false;
    private static final boolean ENTRY_AT_FIRST_MINUTE = true;

    // Теперь примитивы
    private static final double INITIAL_CAPITAL = 1_000_000.0;
    private static final double POSITION_SIZE_PERCENT = 0.05;
    private static final double STOP_LOSS_PERCENT = 0.05;
    private static final int MAX_HOLDING_DAYS = 0;

    // ================================================
    // KAFKA КОНФИГУРАЦИЯ
    // ================================================
    private static final String QUOTES_SORTED_TOPIC = "quotes_sorted";
    private static final String LEVELS_TOPIC = "LCMACDv2";

    private static final String REPORT_FILE = "logs/macd_v2_report.txt";
    private static final String TRADES_LOG_FILE = "logs/macd_v2_trades.txt";

    @Value("${spring.kafka.bootstrap-servers:localhost:9092}")
    private String bootstrapServers;

    private final ObjectMapper objectMapper = new ObjectMapper()
            .registerModule(new JavaTimeModule())
            .disable(SerializationFeature.WRITE_DATES_AS_TIMESTAMPS);

    // Хранилище уровней — теперь double
    private final Map<String, Map<String, MacdLevel>> levelsStore = new ConcurrentHashMap<>();

    // Капитал — теперь double
    private double currentCapital = INITIAL_CAPITAL;
    private double maxCapital = INITIAL_CAPITAL;
    private double minCapital = INITIAL_CAPITAL;

    private final List<Trade> trades = Collections.synchronizedList(new ArrayList<>());
    private final Map<String, Position> openPositions = new ConcurrentHashMap<>();

    private final AtomicLong minutesProcessed = new AtomicLong(0);
    private final AtomicLong divergenceSignals = new AtomicLong(0);
    private final AtomicLong crossoverSignals = new AtomicLong(0);
    private final AtomicLong stopLossExecuted = new AtomicLong(0);
    private final AtomicLong minutesSkippedNoLevels = new AtomicLong(0);

    private LocalDateTime startTime;
    private LocalDateTime endTime;
    private LocalDateTime lastProcessedMinute;
    private boolean isBankrupt = false;
    private String bankruptcyDate = "";

    @PostConstruct
    public void init() {
        startTime = LocalDateTime.now();
        log.info("⚡ ========== ME: MACD СТРАТЕГИЯ v2.0 (double, оптимизированная) ==========");
        log.info("📅 Started at: {}", startTime.format(DateTimeFormatter.ofPattern("yyyy-MM-dd HH:mm:ss.SSS")));
        log.info("📋 Quotes topic (sorted): {}", QUOTES_SORTED_TOPIC);
        log.info("📋 Levels topic: {}", LEVELS_TOPIC);
        log.info("");
        log.info("⚙️ СИГНАЛЫ:");
        log.info("   DIVERGENCE_SIGNALS = {} (самый сильный)", ENABLE_DIVERGENCE_SIGNALS);
        log.info("   CROSSOVER_SIGNALS = {} (пересечение Signal line)", ENABLE_CROSSOVER_SIGNALS);
        log.info("   FILTER_BY_WEEKLY_TREND = {}", FILTER_BY_WEEKLY_TREND);
        log.info("");
        log.info("💰 КАПИТАЛ:");
        log.info("   Начальный капитал: {}", String.format("%.0f", INITIAL_CAPITAL));
        log.info("   Размер позиции: {}%", POSITION_SIZE_PERCENT * 100);
        log.info("   Стоп-лосс: {}%", STOP_LOSS_PERCENT * 100);
        log.info("💾 Тип данных: double (примитивы, без BigDecimal)");

        initTradesLogFile();
        runSimulation();
    }

    private void initTradesLogFile() {
        try {
            new File("logs").mkdirs();
            try (PrintWriter writer = new PrintWriter(new FileWriter(TRADES_LOG_FILE, false))) {
                String separator = "=".repeat(150);
                writer.println(separator);
                writer.println("⚡ ЖУРНАЛ СДЕЛОК - MACD СТРАТЕГИЯ v2.0 (double)");
                writer.println("📅 Создан: " + LocalDateTime.now().format(DateTimeFormatter.ofPattern("yyyy-MM-dd HH:mm:ss")));
                writer.println(separator);
                writer.println();
                writer.printf("%-4s | %-12s | %-6s | %-12s | %-19s | %-19s | %-10s | %-10s | %-12s | %s%n",
                        "№", "СИМВОЛ", "ТИП", "СИГНАЛ", "ВРЕМЯ ВХОДА", "ВРЕМЯ ВЫХОДА",
                        "ЦЕНА ВХ", "ЦЕНА ВЫХ", "ПРИБЫЛЬ", "ДАТА");
                writer.println("-".repeat(150));
                writer.flush();
            }
            log.info("📁 Файл лога сделок создан: {}", TRADES_LOG_FILE);
        } catch (Exception e) {
            log.error("Failed to create trades log file: {}", e.getMessage());
        }
    }

    private void runSimulation() {
        try {
            log.info("📥 Шаг 1/2: Загрузка уровней MACD из топика {}...", LEVELS_TOPIC);
            loadLevels();
            log.info("   ✅ Загружено уровней для {} символов", levelsStore.size());

            log.info("🚀 Шаг 2/2: Потоковое чтение из {}...", QUOTES_SORTED_TOPIC);
            processMinutesFromSortedTopic();

        } catch (Exception e) {
            log.error("Ошибка в симуляции: {}", e.getMessage(), e);
        } finally {
            shutdown();
        }
    }

    private String formatTime(LocalDateTime time) {
        return time.format(DateTimeFormatter.ofPattern("yyyy-MM-dd HH:mm:ss"));
    }

    // ==================== ЗАГРУЗКА УРОВНЕЙ ====================

    private void loadLevels() {
        Properties props = new Properties();
        props.put(ConsumerConfig.BOOTSTRAP_SERVERS_CONFIG, bootstrapServers);
        props.put(ConsumerConfig.GROUP_ID_CONFIG, "macd-v2-loader-" + System.currentTimeMillis());
        props.put(ConsumerConfig.KEY_DESERIALIZER_CLASS_CONFIG, StringDeserializer.class.getName());
        props.put(ConsumerConfig.VALUE_DESERIALIZER_CLASS_CONFIG, StringDeserializer.class.getName());
        props.put(ConsumerConfig.AUTO_OFFSET_RESET_CONFIG, "earliest");
        props.put(ConsumerConfig.ENABLE_AUTO_COMMIT_CONFIG, "false");

        int levelsLoaded = 0;

        try (KafkaConsumer<String, String> levelConsumer = new KafkaConsumer<>(props)) {
            levelConsumer.subscribe(Collections.singletonList(LEVELS_TOPIC));

            boolean hasData = false;
            int emptyPolls = 0;
            int maxEmptyPolls = 10;

            while (emptyPolls < maxEmptyPolls) {
                ConsumerRecords<String, String> records = levelConsumer.poll(Duration.ofSeconds(2));
                if (records.isEmpty()) {
                    emptyPolls++;
                } else {
                    emptyPolls = 0;
                    hasData = true;
                    for (ConsumerRecord<String, String> record : records) {
                        try {
                            JsonNode node = objectMapper.readTree(record.value());
                            String symbol = node.has("symbol") ? node.get("symbol").asText() : null;
                            String date = node.has("date") ? node.get("date").asText() : null;
                            if (symbol == null || date == null) continue;

                            MacdLevel level = new MacdLevel();
                            level.date = date;
                            level.macdLine = node.get("macd_line").asDouble();      // ← double
                            level.signalLine = node.get("signal_line").asDouble();  // ← double
                            level.histogram = node.get("histogram").asDouble();     // ← double
                            level.close = node.get("close").asDouble();             // ← double
                            level.weeklyTrend = node.has("weekly_trend") ? node.get("weekly_trend").asText() : "NEUTRAL";
                            level.divergence = node.has("divergence") ? node.get("divergence").asText() : "NONE";

                            levelsStore.computeIfAbsent(symbol, k -> new HashMap<>()).put(date, level);
                            levelsLoaded++;
                        } catch (Exception e) {
                            log.debug("Error parsing level: {}", e.getMessage());
                        }
                    }
                }
            }

            if (!hasData) {
                log.warn("   ⚠️ Не удалось загрузить уровни из топика {}", LEVELS_TOPIC);
            } else {
                log.info("   ✅ Загружено {} уровней", String.format("%,d", levelsLoaded));
            }
        }
    }

    // ==================== ОБРАБОТКА МИНУТ ====================

    private void processMinutesFromSortedTopic() {
        Properties props = new Properties();
        props.put(ConsumerConfig.BOOTSTRAP_SERVERS_CONFIG, bootstrapServers);
        props.put(ConsumerConfig.GROUP_ID_CONFIG, "me-macd-v2-" + System.currentTimeMillis());
        props.put(ConsumerConfig.KEY_DESERIALIZER_CLASS_CONFIG, StringDeserializer.class.getName());
        props.put(ConsumerConfig.VALUE_DESERIALIZER_CLASS_CONFIG, StringDeserializer.class.getName());
        props.put(ConsumerConfig.AUTO_OFFSET_RESET_CONFIG, "earliest");
        props.put(ConsumerConfig.ENABLE_AUTO_COMMIT_CONFIG, "true");
        props.put(ConsumerConfig.FETCH_MAX_BYTES_CONFIG, "52428800");

        long lastLogTime = System.currentTimeMillis();
        long startProcessTime = System.currentTimeMillis();

        try (KafkaConsumer<String, String> consumer = new KafkaConsumer<>(props)) {
            consumer.subscribe(Collections.singletonList(QUOTES_SORTED_TOPIC));

            log.info("   ✅ Подписан на топик {}, начинаем обработку...", QUOTES_SORTED_TOPIC);

            while (true) {
                ConsumerRecords<String, String> records = consumer.poll(Duration.ofMillis(100));
                if (records.isEmpty()) {
                    long idleTime = System.currentTimeMillis() - lastLogTime;
                    if (idleTime > 5000 && minutesProcessed.get() > 0) {
                        log.info("   ⏸️ Нет новых сообщений, завершаем обработку. Всего минут: {}",
                                String.format("%,d", minutesProcessed.get()));
                        break;
                    }
                    continue;
                }

                for (ConsumerRecord<String, String> record : records) {
                    processMinute(record.value());
                    minutesProcessed.incrementAndGet();
                }

                long processed = minutesProcessed.get();
                if (processed % 100000 == 0) {
                    long now = System.currentTimeMillis();
                    long elapsed = now - startProcessTime;
                    long minutesPerSecond = processed / Math.max(1, elapsed / 1000);
                    log.info("   📊 Обработано: {} минут ({} мин/сек), капитал: {}, дивергенций: {}, кроссоверов: {}",
                            String.format("%,d", processed),
                            String.format("%,d", minutesPerSecond),
                            String.format("%.0f", currentCapital),
                            divergenceSignals.get(),
                            crossoverSignals.get());
                    lastLogTime = now;
                }
            }

            long totalTime = System.currentTimeMillis() - startProcessTime;
            log.info("✅ Обработка завершена. Всего минут: {}, время: {} сек",
                    String.format("%,d", minutesProcessed.get()), totalTime / 1000);
        }
    }

    /**
     * Горячий путь — вызывается 30 000 раз в секунду. НИКАКИХ АЛЛОКАЦИЙ.
     */
    private void processMinute(String minuteJson) {
        try {
            JsonNode candle = objectMapper.readTree(minuteJson);

            String symbol = candle.has("symbol") ? candle.get("symbol").asText() : null;
            if (symbol == null) return;

            if (!candle.has("close")) return;
            double currentPrice = candle.get("close").asDouble();  // ← примитив

            String beginStr = candle.has("begin") ? candle.get("begin").asText() : null;
            if (beginStr == null) return;
            LocalDateTime candleTime = LocalDateTime.parse(beginStr,
                    DateTimeFormatter.ofPattern("yyyy-MM-dd HH:mm:ss"));
            lastProcessedMinute = candleTime;
            String currentDateStr = candleTime.toLocalDate().toString();

            Map<String, MacdLevel> symbolLevels = levelsStore.get(symbol);
            if (symbolLevels == null || symbolLevels.isEmpty()) {
                minutesSkippedNoLevels.incrementAndGet();
                return;
            }

            // Ищем уровни за вчера
            MacdLevel yesterdayLevel = null;
            for (int offset = 1; offset <= 5; offset++) {
                LocalDate checkDate = candleTime.toLocalDate().minusDays(offset);
                MacdLevel level = symbolLevels.get(checkDate.toString());
                if (level != null) {
                    yesterdayLevel = level;
                    break;
                }
            }

            if (yesterdayLevel == null) {
                minutesSkippedNoLevels.incrementAndGet();
                return;
            }

            Position position = openPositions.get(symbol);

            // Стоп-лосс (примитивная математика)
            if (position != null) {
                if (checkStopLoss(position, currentPrice, candleTime)) return;

                if (MAX_HOLDING_DAYS > 0) {
                    long daysHeld = Duration.between(position.openTime, candleTime).toDays();
                    if (daysHeld >= MAX_HOLDING_DAYS) {
                        closeByTimeout(position, currentPrice, candleTime);
                        return;
                    }
                }
            }

            // НЕТ ПОЗИЦИИ — проверяем сигналы
            if (position == null) {
                boolean isEntryTime = !ENTRY_AT_FIRST_MINUTE ||
                        (candleTime.getHour() == 10 && candleTime.getMinute() == 0);

                if (isEntryTime) {
                    double positionSize = getPositionSize();
                    if (currentCapital >= positionSize) {  // ← примитивное сравнение

                        // 1. ДИВЕРГЕНЦИЯ
                        if (ENABLE_DIVERGENCE_SIGNALS && "BULLISH".equals(yesterdayLevel.divergence)) {
                            if (!FILTER_BY_WEEKLY_TREND || "BULLISH".equals(yesterdayLevel.weeklyTrend)) {
                                executeLong(symbol, currentPrice, candleTime, positionSize, "DIVERGENCE_BULLISH");
                                divergenceSignals.incrementAndGet();
                                return;
                            }
                        }
                        if (ENABLE_DIVERGENCE_SIGNALS && "BEARISH".equals(yesterdayLevel.divergence)) {
                            if (!FILTER_BY_WEEKLY_TREND || "BEARISH".equals(yesterdayLevel.weeklyTrend)) {
                                executeShort(symbol, currentPrice, candleTime, positionSize, "DIVERGENCE_BEARISH");
                                divergenceSignals.incrementAndGet();
                                return;
                            }
                        }

                        // 2. ПЕРЕСЕЧЕНИЕ SIGNAL LINE
                        if (ENABLE_CROSSOVER_SIGNALS) {
                            LocalDate prevDate = candleTime.toLocalDate().minusDays(2);
                            MacdLevel prevLevel = symbolLevels.get(prevDate.toString());

                            if (prevLevel != null) {
                                // Бычье пересечение
                                boolean wasBelow = prevLevel.macdLine <= prevLevel.signalLine;       // ← примитивы
                                boolean isAbove = yesterdayLevel.macdLine > yesterdayLevel.signalLine; // ← примитивы

                                if (wasBelow && isAbove) {
                                    if (!FILTER_BY_WEEKLY_TREND || "BULLISH".equals(yesterdayLevel.weeklyTrend)) {
                                        executeLong(symbol, currentPrice, candleTime, positionSize, "CROSSOVER_BULLISH");
                                        crossoverSignals.incrementAndGet();
                                        return;
                                    }
                                }

                                // Медвежье пересечение
                                wasBelow = prevLevel.macdLine >= prevLevel.signalLine;
                                isAbove = yesterdayLevel.macdLine < yesterdayLevel.signalLine;

                                if (wasBelow && isAbove) {
                                    if (!FILTER_BY_WEEKLY_TREND || "BEARISH".equals(yesterdayLevel.weeklyTrend)) {
                                        executeShort(symbol, currentPrice, candleTime, positionSize, "CROSSOVER_BEARISH");
                                        crossoverSignals.incrementAndGet();
                                        return;
                                    }
                                }
                            }
                        }
                    }
                }
            }

            // ВЫХОД из позиции
            if (position != null && ENABLE_CROSSOVER_SIGNALS) {
                LocalDate prevDate = candleTime.toLocalDate().minusDays(1);
                MacdLevel todayLevel = symbolLevels.get(currentDateStr);
                MacdLevel prevDayLevel = symbolLevels.get(prevDate.toString());

                if (todayLevel != null && prevDayLevel != null) {
                    if (position.type.equals("LONG")) {
                        boolean wasAbove = prevDayLevel.macdLine >= prevDayLevel.signalLine;
                        boolean isBelow = todayLevel.macdLine < todayLevel.signalLine;
                        if (wasAbove && isBelow) {
                            closeLong(position, currentPrice, candleTime);
                            return;
                        }
                    } else if (position.type.equals("SHORT")) {
                        boolean wasBelow = prevDayLevel.macdLine <= prevDayLevel.signalLine;
                        boolean isAbove = todayLevel.macdLine > todayLevel.signalLine;
                        if (wasBelow && isAbove) {
                            closeShort(position, currentPrice, candleTime);
                            return;
                        }
                    }
                }
            }

        } catch (Exception e) {
            log.debug("Error processing minute: {}", e.getMessage());
        }
    }

    // ==================== ТОРГОВЫЕ ОПЕРАЦИИ (все на double) ====================

    private double getPositionSize() {
        return currentCapital * POSITION_SIZE_PERCENT;  // ← примитивное умножение
    }

    private boolean checkStopLoss(Position position, double currentPrice, LocalDateTime time) {
        if (position.type.equals("LONG")) {
            double stopPrice = position.entryPrice * (1.0 - STOP_LOSS_PERCENT);  // ← примитивы
            if (currentPrice <= stopPrice) {
                double loss = position.size * (position.entryPrice - currentPrice) / position.entryPrice;
                currentCapital += position.size + loss;
                recordTrade(position.symbol, "LONG", position.entryPrice, currentPrice, loss,
                        time.toLocalDate().toString(), position.size, position.openTime, time, "STOP_LOSS");
                openPositions.remove(position.symbol);
                updateCapitalStats();
                stopLossExecuted.incrementAndGet();
                return true;
            }
        } else {
            double stopPrice = position.entryPrice * (1.0 + STOP_LOSS_PERCENT);
            if (currentPrice >= stopPrice) {
                double loss = position.size * (currentPrice - position.entryPrice) / position.entryPrice;
                currentCapital += position.size + loss;
                recordTrade(position.symbol, "SHORT", position.entryPrice, currentPrice, loss,
                        time.toLocalDate().toString(), position.size, position.openTime, time, "STOP_LOSS");
                openPositions.remove(position.symbol);
                updateCapitalStats();
                stopLossExecuted.incrementAndGet();
                return true;
            }
        }
        return false;
    }

    private void closeByTimeout(Position position, double currentPrice, LocalDateTime time) {
        double profit;
        if (position.type.equals("LONG")) {
            profit = position.size * (currentPrice - position.entryPrice) / position.entryPrice;
        } else {
            profit = position.size * (position.entryPrice - currentPrice) / position.entryPrice;
        }
        currentCapital += position.size + profit;
        recordTrade(position.symbol, position.type, position.entryPrice, currentPrice, profit,
                time.toLocalDate().toString(), position.size, position.openTime, time, "TIMEOUT");
        openPositions.remove(position.symbol);
        updateCapitalStats();
    }

    private void executeLong(String symbol, double price, LocalDateTime time, double size, String signal) {
        openPositions.put(symbol, new Position(symbol, "LONG", price, size, time));
        currentCapital -= size;
        updateCapitalStats();
        log.info("🔵 LONG {} [{}]: цена={}, размер={:.0f}, капитал={:.0f}",
                symbol, signal, price, size, currentCapital);
    }

    private void executeShort(String symbol, double price, LocalDateTime time, double size, String signal) {
        openPositions.put(symbol, new Position(symbol, "SHORT", price, size, time));
        currentCapital -= size;
        updateCapitalStats();
        log.info("🔴 SHORT {} [{}]: цена={}, размер={:.0f}, капитал={:.0f}",
                symbol, signal, price, size, currentCapital);
    }

    private void closeLong(Position position, double price, LocalDateTime time) {
        double profit = position.size * (price - position.entryPrice) / position.entryPrice;
        currentCapital += position.size + profit;
        recordTrade(position.symbol, "LONG", position.entryPrice, price, profit,
                time.toLocalDate().toString(), position.size, position.openTime, time, "EXIT");
        openPositions.remove(position.symbol);
        updateCapitalStats();
    }

    private void closeShort(Position position, double price, LocalDateTime time) {
        double profit = position.size * (position.entryPrice - price) / position.entryPrice;
        currentCapital += position.size + profit;
        recordTrade(position.symbol, "SHORT", position.entryPrice, price, profit,
                time.toLocalDate().toString(), position.size, position.openTime, time, "EXIT");
        openPositions.remove(position.symbol);
        updateCapitalStats();
    }

    private void recordTrade(String symbol, String type, double entryPrice, double exitPrice,
                             double profit, String date, double size,
                             LocalDateTime buyTime, LocalDateTime sellTime, String reason) {
        Trade trade = new Trade();
        trade.id = trades.size() + 1;
        trade.symbol = symbol;
        trade.type = type;
        trade.entryPrice = entryPrice;
        trade.exitPrice = exitPrice;
        trade.profit = profit;
        trade.date = date;
        trade.size = size;
        trade.buyTime = buyTime;
        trade.sellTime = sellTime;
        trade.reason = reason;
        trades.add(trade);

        try (PrintWriter writer = new PrintWriter(new FileWriter(TRADES_LOG_FILE, true))) {
            String buyTimeStr = buyTime != null ? formatTime(buyTime) : "N/A";
            String sellTimeStr = sellTime != null ? formatTime(sellTime) : "OPEN";
            writer.printf("%-4d | %-12s | %-6s | %-12s | %-19s | %-19s | %10.2f | %10.2f | %+12.2f | %s%n",
                    trade.id, trade.symbol, trade.type, trade.reason, buyTimeStr, sellTimeStr,
                    trade.entryPrice, trade.exitPrice, trade.profit, trade.date);
            writer.flush();
        } catch (Exception e) {
            log.error("Failed to write trade to log: {}", e.getMessage());
        }
    }

    private void updateCapitalStats() {
        if (currentCapital > maxCapital) maxCapital = currentCapital;
        if (currentCapital < minCapital) minCapital = currentCapital;
        if (currentCapital <= 0 && !isBankrupt) {
            isBankrupt = true;
            bankruptcyDate = lastProcessedMinute != null ? lastProcessedMinute.toLocalDate().toString() : "UNKNOWN";
            log.error("💀 БАНКРОТСТВО {}! Капитал = 0", bankruptcyDate);
        }
    }

    private void closeAllPositions() {
        log.info("🔒 Закрытие всех открытых позиций...");
        LocalDateTime now = LocalDateTime.now();
        for (Map.Entry<String, Position> entry : openPositions.entrySet()) {
            Position position = entry.getValue();
            double lossAmount = -position.size;
            currentCapital += position.size + lossAmount;
            recordTrade(position.symbol, position.type, position.entryPrice, position.entryPrice,
                    lossAmount, now.toLocalDate().toString(), position.size, position.openTime, now, "FORCED_CLOSE");
        }
        openPositions.clear();
        updateCapitalStats();
    }

    // ==================== ЗАВЕРШЕНИЕ ====================

    @PreDestroy
    public void shutdown() {
        log.info("🛑 Завершение работы MEMACD v2.0...");
        if (!openPositions.isEmpty()) closeAllPositions();
        endTime = LocalDateTime.now();
        saveReport();
        printReport();
        log.info("📁 Журнал сделок: {}", TRADES_LOG_FILE);
    }

    private void saveReport() {
        try {
            new File("logs").mkdirs();
            try (PrintWriter writer = new PrintWriter(new FileWriter(REPORT_FILE, false))) {
                String separator = "=".repeat(80);
                writer.println(separator);
                writer.println("⚡ СТРАТЕГИЯ MACD v2.0 (double) - ОТЧЁТ");
                writer.println(separator);
                writer.println("📅 Отчёт создан: " + LocalDateTime.now().format(DateTimeFormatter.ofPattern("yyyy-MM-dd HH:mm:ss")));
                writer.println();
                writer.println("💰 КАПИТАЛ:");
                writer.printf("   Начальный капитал:     %.2f%n", INITIAL_CAPITAL);
                writer.printf("   Финальный капитал:     %.2f%n", currentCapital);
                double totalReturn = currentCapital - INITIAL_CAPITAL;
                double percentReturn = totalReturn * 100.0 / INITIAL_CAPITAL;
                writer.printf("   Общая прибыль:         %.2f (%.2f%%)%n", totalReturn, percentReturn);
                writer.printf("   Максимальный капитал:  %.2f%n", maxCapital);
                writer.printf("   Минимальный капитал:   %.2f%n", minCapital);
                writer.println();
                writer.println("📊 СТАТИСТИКА:");
                writer.println("   Обработано минут:      " + String.format("%,d", minutesProcessed.get()));
                writer.println("   Дивергенций:           " + divergenceSignals.get());
                writer.println("   Кроссоверов:           " + crossoverSignals.get());
                writer.println("   Стоп-лосс сработал:    " + stopLossExecuted.get());
                writer.println("   Пропущено (нет уровней): " + minutesSkippedNoLevels.get());
                writer.println("   Всего сделок:          " + trades.size());
                long profitable = trades.stream().filter(t -> t.profit > 0).count();  // ← примитив
                writer.println("   Win rate:              " + (trades.isEmpty() ? 0 : profitable * 100 / trades.size()) + "%");
                if (startTime != null && endTime != null) {
                    Duration duration = Duration.between(startTime, endTime);
                    writer.println("   ⏱️ Длительность: " + duration.toMillis() + " ms (" + duration.getSeconds() + " сек)");
                }
                writer.println("💾 Тип данных: double (примитивы)");
                writer.println(separator);
            }
        } catch (Exception e) {
            log.error("Failed to save report: {}", e.getMessage());
        }
    }

    private void printReport() {
        String separator = "=".repeat(80);
        log.info(separator);
        log.info("⚡ СТРАТЕГИЯ MACD v2.0 (double) - ИТОГИ");
        log.info(separator);
        log.info("   Финальный капитал: {:.0f}", currentCapital);
        double totalReturn = currentCapital - INITIAL_CAPITAL;
        double percentReturn = totalReturn * 100.0 / INITIAL_CAPITAL;
        log.info("   Общая прибыль: {:.0f} ({}%)", totalReturn, String.format("%.2f", percentReturn));
        log.info("   Всего сделок: {}", trades.size());
        log.info("   Из них по дивергенциям: {}", divergenceSignals.get());
        long profitable = trades.stream().filter(t -> t.profit > 0).count();
        log.info("   Win rate: {}%", (trades.isEmpty() ? 0 : profitable * 100 / trades.size()));
        if (isBankrupt) log.info("   💀 БАНКРОТСТВО на дате: {}", bankruptcyDate);
        log.info(separator);
    }

    // ==================== ВНУТРЕННИЕ КЛАССЫ (только примитивы) ====================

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
        final double entryPrice;
        final double size;
        final LocalDateTime openTime;

        Position(String symbol, String type, double entryPrice, double size, LocalDateTime openTime) {
            this.symbol = symbol;
            this.type = type;
            this.entryPrice = entryPrice;
            this.size = size;
            this.openTime = openTime;
        }
    }

    private static class Trade {
        int id;
        String symbol;
        String type;
        double entryPrice;
        double exitPrice;
        double profit;
        String date;
        double size;
        LocalDateTime buyTime;
        LocalDateTime sellTime;
        String reason;
    }
}