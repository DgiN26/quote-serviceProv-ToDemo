package com.example.quote_service.kafka;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.databind.SerializationFeature;
import com.fasterxml.jackson.datatype.jsr310.JavaTimeModule;
import org.apache.kafka.clients.consumer.ConsumerConfig;
import org.apache.kafka.common.serialization.Serdes;
import org.apache.kafka.streams.KafkaStreams;
import org.apache.kafka.streams.StreamsBuilder;
import org.apache.kafka.streams.StreamsConfig;
import org.apache.kafka.streams.Topology;
import org.apache.kafka.streams.kstream.Consumed;
import org.apache.kafka.streams.kstream.KStream;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.stereotype.Component;

import jakarta.annotation.PostConstruct;
import jakarta.annotation.PreDestroy;
import java.io.File;
import java.io.FileWriter;
import java.io.PrintWriter;
import java.math.BigDecimal;
import java.math.RoundingMode;
import java.nio.file.Paths;
import java.time.Duration;
import java.time.LocalDateTime;
import java.time.format.DateTimeFormatter;
import java.util.*;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.atomic.AtomicLong;

/**
 * ЭТАП 2: Исполнитель сигналов (Minute)
 * Профиль: execute
 *
 * Работает на минутных свечах из топика "quotes"
 * Загружает уровни из файла (рассчитанные LevelsCalculator)
 * Проверяет пробой на каждой минутной свече
 * Учитывает гэпы (вход по рыночной цене)
 *
 * ОПТИМИЗИРОВАНАЯ ВЕРСИЯ:
 * - Уровни хранятся в Map<symbol, TurtleLevels> для O(1) доступа
 * - Убраны частые логирования для ускорения
 * - Оптимизированы операции с BigDecimal
 */
//@Component
public class MinuteExecutor {

    private static final Logger log = LoggerFactory.getLogger(MinuteExecutor.class);

    private static final String INPUT_TOPIC = "quotes";
    private static final String LEVELS_FILE = "logs/levels.json";
    private static final String REPORT_FILE = "logs/minute_executor_report.txt";

    // Параметры стратегии
    private static final int SYSTEM1_ENTRY = 20;
    private static final int SYSTEM1_EXIT = 10;
    private static final int SYSTEM2_ENTRY = 55;
    private static final int SYSTEM2_EXIT = 20;

    // Параметры капитала и риск-менеджмента
    private static final BigDecimal INITIAL_CAPITAL = new BigDecimal("1000000");
    private static final BigDecimal POSITION_SIZE_PERCENT = new BigDecimal("0.50"); // 2% от капитала
    private static final BigDecimal STOP_LOSS_PERCENT = new BigDecimal("0.02"); // 5% стоп-лосс

    @Value("${spring.kafka.bootstrap-servers:localhost:9092}")
    private String bootstrapServers;

    private final ObjectMapper objectMapper = new ObjectMapper()
            .registerModule(new JavaTimeModule())
            .disable(SerializationFeature.WRITE_DATES_AS_TIMESTAMPS);

    private KafkaStreams kafkaStreams;

    // Текущий капитал
    private BigDecimal currentCapital = INITIAL_CAPITAL;
    private BigDecimal maxCapital = INITIAL_CAPITAL;
    private BigDecimal minCapital = INITIAL_CAPITAL;

    // Статистика
    private final AtomicLong messagesProcessed = new AtomicLong(0);
    private final AtomicLong signalsExecuted = new AtomicLong(0);
    private final AtomicLong stopLossExecuted = new AtomicLong(0);
    private final AtomicLong signalsFilteredNoLevels = new AtomicLong(0);
    private long lastLogTime = 0;

    private final List<Trade> trades = new ArrayList<>();
    private final Map<String, Position> openPositions = new ConcurrentHashMap<>();

    // ОПТИМИЗАЦИЯ: Уровни хранятся в Map<symbol, TurtleLevels> для O(1) доступа
    private final Map<String, LevelsCalculator.TurtleLevels> latestLevels = new ConcurrentHashMap<>();

    private LocalDateTime startTime;
    private LocalDateTime endTime;
    private LocalDateTime lastCandleTime;  // ← НОВОЕ ПОЛЕ: время последней обработанной свечи
    private boolean isBankrupt = false;
    private String bankruptcyDate = "";

    @PostConstruct
    public void init() {
        startTime = LocalDateTime.now();
        log.info("⚡ ========== ЭТАП 2: ИСПОЛНИТЕЛЬ СИГНАЛОВ (MINUTE) ==========");
        log.info("📅 Started at: {}", startTime.format(DateTimeFormatter.ofPattern("yyyy-MM-dd HH:mm:ss.SSS")));
        log.info("📋 Input topic: {}", INPUT_TOPIC);
        log.info("💾 Levels file: {}", LEVELS_FILE);
        log.info("💰 Initial capital: {}", INITIAL_CAPITAL);
        log.info("💰 Position size: {}% of capital", POSITION_SIZE_PERCENT.multiply(new BigDecimal("100")));
        log.info("🛑 Stop loss: {}%", STOP_LOSS_PERCENT.multiply(new BigDecimal("100")));
        log.info("🏷️ Profile: execute");
        log.info("⚡ OPTIMIZED: O(1) levels lookup");
        log.info("🔧 Single thread mode: NUM_STREAM_THREADS=1");

        loadLevelsFromFile();
        startStreams();
    }

    private void loadLevelsFromFile() {
        File file = new File(LEVELS_FILE);
        if (file.exists()) {
            try {
                // Загружаем все уровни
                Map<String, LevelsCalculator.TurtleLevels> allLevels = objectMapper.readValue(file,
                        new com.fasterxml.jackson.core.type.TypeReference<Map<String, LevelsCalculator.TurtleLevels>>() {});

                // ОПТИМИЗАЦИЯ: Сохраняем только последний актуальный уровень для каждого символа
                for (Map.Entry<String, LevelsCalculator.TurtleLevels> entry : allLevels.entrySet()) {
                    String fullKey = entry.getKey();
                    String symbol = fullKey.split("_")[0];
                    LevelsCalculator.TurtleLevels levels = entry.getValue();

                    LevelsCalculator.TurtleLevels existing = latestLevels.get(symbol);
                    if (existing == null || levels.date.compareTo(existing.date) > 0) {
                        latestLevels.put(symbol, levels);
                    }
                }

                log.info("💾 Loaded {} levels from file, optimized to {} latest levels",
                        allLevels.size(), latestLevels.size());
            } catch (Exception e) {
                log.error("Failed to load levels from file: {}", e.getMessage());
            }
        } else {
            log.error("❌ Levels file not found! Please run LevelsCalculator first (profile=calculate)");
        }
    }

    private void startStreams() {
        Properties props = new Properties();
        String appId = "minute-executor-" + System.currentTimeMillis();
        props.put(StreamsConfig.APPLICATION_ID_CONFIG, appId);
        props.put(StreamsConfig.BOOTSTRAP_SERVERS_CONFIG, bootstrapServers);
        props.put(StreamsConfig.DEFAULT_KEY_SERDE_CLASS_CONFIG, Serdes.String().getClass());
        props.put(StreamsConfig.DEFAULT_VALUE_SERDE_CLASS_CONFIG, Serdes.String().getClass());
        props.put(StreamsConfig.COMMIT_INTERVAL_MS_CONFIG, 5000);
        props.put(StreamsConfig.NUM_STREAM_THREADS_CONFIG, 6); // ← ИЗМЕНЕНО: 1 поток для детерминизма

        // Читаем с самого начала топика
        props.put(ConsumerConfig.AUTO_OFFSET_RESET_CONFIG, "earliest");
        props.put(ConsumerConfig.MAX_POLL_RECORDS_CONFIG, 1000);

        StreamsBuilder builder = new StreamsBuilder();

        // Читаем поток минутных свечей
        KStream<String, String> minuteStream = builder.stream(INPUT_TOPIC,
                Consumed.with(Serdes.String(), Serdes.String()));

        // Обрабатываем каждую минуту
        minuteStream.foreach((key, value) -> processMinuteCandle(value));

        Topology topology = builder.build();
        log.info("🔧 Topology: {}", topology.describe());

        kafkaStreams = new KafkaStreams(topology, props);

        kafkaStreams.setStateListener((newState, oldState) -> {
            if (newState == KafkaStreams.State.RUNNING) {
                log.info("✅ MinuteExecutor is running");
            }
        });

        kafkaStreams.start();
        log.info("🚀 MinuteExecutor started with ID: {}", appId);
    }

    private void processMinuteCandle(String minuteCandleJson) {
        try {
            long processed = messagesProcessed.incrementAndGet();

            // ОПТИМИЗАЦИЯ: логируем прогресс только раз в 500,000 сообщений
            long now = System.currentTimeMillis();
            if (processed % 500000 == 0 && now - lastLogTime > 10000) {
                lastLogTime = now;
                log.info("📊 Progress: {} messages, {} trades, capital: {}, levels: {}",
                        String.format("%,d", processed), trades.size(),
                        currentCapital.setScale(2, RoundingMode.HALF_UP),
                        latestLevels.size());
            }

            var candle = objectMapper.readTree(minuteCandleJson);

            String symbol = candle.has("symbol") ? candle.get("symbol").asText() : null;
            if (symbol == null) return;

            if (!candle.has("close")) return;
            BigDecimal currentPrice = new BigDecimal(candle.get("close").asText());

            String beginStr = candle.has("begin") ? candle.get("begin").asText() : null;
            if (beginStr == null) return;
            LocalDateTime candleTime = LocalDateTime.parse(beginStr, DateTimeFormatter.ofPattern("yyyy-MM-dd HH:mm:ss"));

            // ← СОХРАНЯЕМ ВРЕМЯ ПОСЛЕДНЕЙ СВЕЧИ
            this.lastCandleTime = candleTime;

            String currentDate = candleTime.toLocalDate().toString();

            // ОПТИМИЗАЦИЯ: O(1) получение уровней вместо перебора 28063 записей
            LevelsCalculator.TurtleLevels levels = latestLevels.get(symbol);
            if (levels == null) {
                signalsFilteredNoLevels.incrementAndGet();
                return;
            }

            Position position = openPositions.get(symbol);
            BigDecimal positionSize = getPositionSize();

            // Проверяем стоп-лосс для открытой позиции
            if (position != null) {
                if (checkStopLoss(position, currentPrice, currentDate, symbol)) {
                    return;
                }
            }

            // Проверяем сигналы System 1 (только если нет позиции и есть капитал)
            if (position == null && currentCapital.compareTo(positionSize) >= 0) {
                if (currentPrice.compareTo(levels.high20) >= 0) {
                    executeLong(symbol, currentPrice, currentDate, positionSize, "S1_Long");
                    return;
                } else if (currentPrice.compareTo(levels.low20) <= 0) {
                    executeShort(symbol, currentPrice, currentDate, positionSize, "S1_Short");
                    return;
                }
            }

            // Проверяем выходы System 1
            if (position != null && position.type.equals("LONG") &&
                    currentPrice.compareTo(levels.low20Exit) <= 0) {
                closeLong(position, currentPrice, currentDate, "S1_Long_Exit");
                return;
            }
            if (position != null && position.type.equals("SHORT") &&
                    currentPrice.compareTo(levels.high20Exit) >= 0) {
                closeShort(position, currentPrice, currentDate, "S1_Short_Exit");
                return;
            }

            // Проверяем сигналы System 2
            if (position == null && currentCapital.compareTo(positionSize) >= 0) {
                if (currentPrice.compareTo(levels.high55) >= 0) {
                    executeLong(symbol, currentPrice, currentDate, positionSize, "S2_Long");
                    return;
                } else if (currentPrice.compareTo(levels.low55) <= 0) {
                    executeShort(symbol, currentPrice, currentDate, positionSize, "S2_Short");
                    return;
                }
            }

            // Проверяем выходы System 2
            if (position != null && position.type.equals("LONG") &&
                    currentPrice.compareTo(levels.low55Exit) <= 0) {
                closeLong(position, currentPrice, currentDate, "S2_Long_Exit");
                return;
            }
            if (position != null && position.type.equals("SHORT") &&
                    currentPrice.compareTo(levels.high55Exit) >= 0) {
                closeShort(position, currentPrice, currentDate, "S2_Short_Exit");
                return;
            }

        } catch (Exception e) {
            log.debug("Error processing minute candle: {}", e.getMessage());
        }
    }

    private BigDecimal getPositionSize() {
        return currentCapital.multiply(POSITION_SIZE_PERCENT).setScale(2, RoundingMode.HALF_UP);
    }

    private boolean checkStopLoss(Position position, BigDecimal currentPrice, String date, String symbol) {
        if (position.type.equals("LONG")) {
            BigDecimal stopPrice = position.entryPrice.multiply(BigDecimal.ONE.subtract(STOP_LOSS_PERCENT));
            if (currentPrice.compareTo(stopPrice) <= 0) {
                BigDecimal lossPercent = position.entryPrice.subtract(currentPrice)
                        .divide(position.entryPrice, 4, RoundingMode.HALF_UP);
                BigDecimal lossAmount = position.size.multiply(lossPercent);
                currentCapital = currentCapital.add(position.size).add(lossAmount);
                recordTrade(symbol, "LONG", position.entryPrice, currentPrice, lossAmount, date + " (SL)", position.size);
                openPositions.remove(symbol);
                updateCapitalStats();
                stopLossExecuted.incrementAndGet();
                log.warn("🛑 SL LONG {}: entry={}, stop={}, loss={}, capital={}",
                        symbol, position.entryPrice, currentPrice, lossAmount.setScale(2, RoundingMode.HALF_UP),
                        currentCapital.setScale(2, RoundingMode.HALF_UP));
                return true;
            }
        } else if (position.type.equals("SHORT")) {
            BigDecimal stopPrice = position.entryPrice.multiply(BigDecimal.ONE.add(STOP_LOSS_PERCENT));
            if (currentPrice.compareTo(stopPrice) >= 0) {
                BigDecimal lossPercent = currentPrice.subtract(position.entryPrice)
                        .divide(position.entryPrice, 4, RoundingMode.HALF_UP);
                BigDecimal lossAmount = position.size.multiply(lossPercent);
                currentCapital = currentCapital.add(position.size).add(lossAmount);
                recordTrade(symbol, "SHORT", position.entryPrice, currentPrice, lossAmount, date + " (SL)", position.size);
                openPositions.remove(symbol);
                updateCapitalStats();
                stopLossExecuted.incrementAndGet();
                log.warn("🛑 SL SHORT {}: entry={}, stop={}, loss={}, capital={}",
                        symbol, position.entryPrice, currentPrice, lossAmount.setScale(2, RoundingMode.HALF_UP),
                        currentCapital.setScale(2, RoundingMode.HALF_UP));
                return true;
            }
        }
        return false;
    }

    private void executeLong(String symbol, BigDecimal price, String date, BigDecimal size, String reason) {
        openPositions.put(symbol, new Position(symbol, "LONG", price, date, size));
        currentCapital = currentCapital.subtract(size);
        updateCapitalStats();
        signalsExecuted.incrementAndGet();
        log.debug("🔵 LONG {}: price={}, size={}, capital={}, reason={}",
                symbol, price, size, currentCapital.setScale(2, RoundingMode.HALF_UP), reason);
    }

    private void executeShort(String symbol, BigDecimal price, String date, BigDecimal size, String reason) {
        openPositions.put(symbol, new Position(symbol, "SHORT", price, date, size));
        currentCapital = currentCapital.subtract(size);
        updateCapitalStats();
        signalsExecuted.incrementAndGet();
        log.debug("🔴 SHORT {}: price={}, size={}, capital={}, reason={}",
                symbol, price, size, currentCapital.setScale(2, RoundingMode.HALF_UP), reason);
    }

    private void closeLong(Position position, BigDecimal price, String date, String reason) {
        BigDecimal profitPercent = price.subtract(position.entryPrice).divide(position.entryPrice, 4, RoundingMode.HALF_UP);
        BigDecimal profitAmount = position.size.multiply(profitPercent);
        currentCapital = currentCapital.add(position.size).add(profitAmount);
        recordTrade(position.symbol, "LONG", position.entryPrice, price, profitAmount, date, position.size);
        openPositions.remove(position.symbol);
        updateCapitalStats();
        log.debug("🟢 CLOSE_LONG {}: entry={}, exit={}, profit={}, capital={}, reason={}",
                position.symbol, position.entryPrice, price, profitAmount.setScale(2, RoundingMode.HALF_UP),
                currentCapital.setScale(2, RoundingMode.HALF_UP), reason);
    }

    private void closeShort(Position position, BigDecimal price, String date, String reason) {
        BigDecimal profitPercent = position.entryPrice.subtract(price).divide(position.entryPrice, 4, RoundingMode.HALF_UP);
        BigDecimal profitAmount = position.size.multiply(profitPercent);
        currentCapital = currentCapital.add(position.size).add(profitAmount);
        recordTrade(position.symbol, "SHORT", position.entryPrice, price, profitAmount, date, position.size);
        openPositions.remove(position.symbol);
        updateCapitalStats();
        log.debug("🟣 CLOSE_SHORT {}: entry={}, exit={}, profit={}, capital={}, reason={}",
                position.symbol, position.entryPrice, price, profitAmount.setScale(2, RoundingMode.HALF_UP),
                currentCapital.setScale(2, RoundingMode.HALF_UP), reason);
    }

    private void recordTrade(String symbol, String type, BigDecimal entryPrice,
                             BigDecimal exitPrice, BigDecimal profit, String date, BigDecimal size) {
        Trade trade = new Trade();
        trade.symbol = symbol;
        trade.type = type;
        trade.entryPrice = entryPrice;
        trade.exitPrice = exitPrice;
        trade.profit = profit;
        trade.date = date;
        trade.size = size;
        trades.add(trade);

        if (currentCapital.compareTo(BigDecimal.ZERO) <= 0 && !isBankrupt) {
            isBankrupt = true;
            bankruptcyDate = date;
            log.error("💀 BANKRUPTCY on {}! Capital = 0", date);
        }
    }

    private void updateCapitalStats() {
        if (currentCapital.compareTo(maxCapital) > 0) {
            maxCapital = currentCapital;
        }
        if (currentCapital.compareTo(minCapital) < 0) {
            minCapital = currentCapital;
        }
    }

    private void closeAllPositions() {
        log.info("🔒 Closing all open positions...");
        for (Map.Entry<String, Position> entry : openPositions.entrySet()) {
            Position position = entry.getValue();
            if (position.type.equals("LONG")) {
                BigDecimal lossAmount = position.size.multiply(new BigDecimal("-1"));
                currentCapital = currentCapital.add(position.size).add(lossAmount);
                recordTrade(position.symbol, "LONG", position.entryPrice, position.entryPrice, lossAmount, "FORCED_CLOSE", position.size);
            } else if (position.type.equals("SHORT")) {
                BigDecimal lossAmount = position.size.multiply(new BigDecimal("-1"));
                currentCapital = currentCapital.add(position.size).add(lossAmount);
                recordTrade(position.symbol, "SHORT", position.entryPrice, position.entryPrice, lossAmount, "FORCED_CLOSE", position.size);
            }
        }
        int closedCount = openPositions.size();
        openPositions.clear();
        updateCapitalStats();
        log.info("🔒 Closed {} positions", closedCount);
    }

    @PreDestroy
    public void shutdown() {
        log.info("🛑 Shutting down MinuteExecutor...");

        if (!openPositions.isEmpty()) {
            closeAllPositions();
        }

        endTime = LocalDateTime.now();

        if (kafkaStreams != null) {
            try {
                kafkaStreams.close(Duration.ofSeconds(30));
            } catch (Exception e) {
                log.error("Error closing streams: {}", e.getMessage());
            }
        }

        saveReport();
        printReport();

        log.info("⚡ Леха го Марафон");
    }

    private void saveReport() {
        try {
            new File("logs").mkdirs();
            try (PrintWriter writer = new PrintWriter(new FileWriter(REPORT_FILE, false))) {
                String separator = "=".repeat(80);

                writer.println(separator);
                writer.println("⚡ ЭТАП 2: ОТЧЁТ ИСПОЛНИТЕЛЯ СИГНАЛОВ (MINUTE)");
                writer.println(separator);
                writer.println("📅 Отчёт создан: " + LocalDateTime.now().format(DateTimeFormatter.ofPattern("yyyy-MM-dd HH:mm:ss")));
                writer.println();
                writer.println("💰 КАПИТАЛ:");
                writer.println("   💰 Начальный капитал:     " + INITIAL_CAPITAL.setScale(2, RoundingMode.HALF_UP));
                writer.println("   💰 Финальный капитал:     " + currentCapital.setScale(2, RoundingMode.HALF_UP));
                BigDecimal totalReturn = currentCapital.subtract(INITIAL_CAPITAL);
                BigDecimal percentReturn = totalReturn.multiply(new BigDecimal("100")).divide(INITIAL_CAPITAL, 2, RoundingMode.HALF_UP);
                writer.println("   📈 Общая прибыль:         " + totalReturn.setScale(2, RoundingMode.HALF_UP) + " (" + percentReturn + "%)");
                writer.println("   📈 Максимальный капитал:  " + maxCapital.setScale(2, RoundingMode.HALF_UP));
                writer.println("   📉 Минимальный капитал:   " + minCapital.setScale(2, RoundingMode.HALF_UP));
                BigDecimal drawdown = maxCapital.subtract(minCapital);
                BigDecimal drawdownPercent = drawdown.multiply(new BigDecimal("100")).divide(maxCapital, 2, RoundingMode.HALF_UP);
                writer.println("   📉 Макс. просадка:        " + drawdown.setScale(2, RoundingMode.HALF_UP) + " (" + drawdownPercent + "%)");
                writer.println();
                writer.println("📊 СТАТИСТИКА ТОРГОВЛИ:");
                writer.println("   📨 Обработано сообщений:   " + String.format("%,d", messagesProcessed.get()));
                writer.println("   🎯 Выполнено сигналов:     " + String.format("%,d", signalsExecuted.get()));
                writer.println("   🛑 Стоп-лосс сработал:     " + stopLossExecuted.get() + " раз");
                writer.println("   ⏭️ Нет уровней:            " + signalsFilteredNoLevels.get());
                writer.println("   📊 Всего сделок:           " + trades.size());

                long profitableTrades = trades.stream().filter(t -> t.profit.compareTo(BigDecimal.ZERO) > 0).count();
                long losingTrades = trades.stream().filter(t -> t.profit.compareTo(BigDecimal.ZERO) < 0).count();
                BigDecimal totalProfit = trades.stream().map(t -> t.profit).reduce(BigDecimal.ZERO, BigDecimal::add);
                BigDecimal avgProfit = trades.isEmpty() ? BigDecimal.ZERO : totalProfit.divide(new BigDecimal(trades.size()), 2, RoundingMode.HALF_UP);

                writer.println("   🟢 Прибыльных сделок:     " + profitableTrades);
                writer.println("   🔴 Убыточных сделок:      " + losingTrades);
                writer.println("   📈 Средняя прибыль:       " + avgProfit.setScale(2, RoundingMode.HALF_UP));
                writer.println("   📊 Win rate:              " + (trades.isEmpty() ? 0 : profitableTrades * 100 / trades.size()) + "%");
                writer.println();

                // ← НОВОЕ: информация о последней свече
                if (lastCandleTime != null) {
                    writer.println("🕐 ПОСЛЕДНЯЯ ОБРАБОТАННАЯ СВЕЧА:");
                    writer.println("   📅 Дата и время: " + lastCandleTime.format(DateTimeFormatter.ofPattern("yyyy-MM-dd HH:mm:ss")));
                    writer.println();
                }

                if (isBankrupt) {
                    writer.println("💀 БАНКРОТСТВО!");
                    writer.println("   📅 Дата банкротства:     " + bankruptcyDate);
                    writer.println();
                }

                if (startTime != null && endTime != null) {
                    Duration duration = Duration.between(startTime, endTime);
                    writer.println("⏱️ ВРЕМЯ ВЫПОЛНЕНИЯ:");
                    writer.println("   📅 Начало:   " + startTime.format(DateTimeFormatter.ofPattern("yyyy-MM-dd HH:mm:ss.SSS")));
                    writer.println("   📅 Окончание: " + endTime.format(DateTimeFormatter.ofPattern("yyyy-MM-dd HH:mm:ss.SSS")));
                    writer.println("   ⏱️ Длительность: " + duration.toMillis() + " ms (" + duration.getSeconds() + " сек)");
                }

                if (!trades.isEmpty()) {
                    writer.println();
                    writer.println("📋 ДЕТАЛИ СДЕЛОК (первые 100):");
                    writer.println("-".repeat(100));
                    writer.printf("%-12s | %-6s | %10s | %10s | %12s | %10s | %s%n",
                            "SYMBOL", "TYPE", "ENTRY", "EXIT", "PROFIT", "SIZE", "DATE");
                    writer.println("-".repeat(100));

                    trades.stream().limit(100).forEach(t -> {
                        writer.printf("%-12s | %-6s | %10.2f | %10.2f | %+12.2f | %10.2f | %s%n",
                                t.symbol, t.type, t.entryPrice, t.exitPrice, t.profit, t.size, t.date);
                    });
                    writer.println("-".repeat(100));
                }

                writer.println(separator);
                writer.flush();
            }
        } catch (Exception e) {
            log.error("Failed to save report: {}", e.getMessage());
        }
    }

    private void printReport() {
        String separator = "=".repeat(80);
        log.info(separator);
        log.info("⚡ ЭТАП 2: ИСПОЛНИТЕЛЬ СИГНАЛОВ ЗАВЕРШЁН");
        log.info(separator);
        log.info("   💰 Начальный капитал:     {}", INITIAL_CAPITAL.setScale(2, RoundingMode.HALF_UP));
        log.info("   💰 Финальный капитал:     {}", currentCapital.setScale(2, RoundingMode.HALF_UP));
        BigDecimal totalReturn = currentCapital.subtract(INITIAL_CAPITAL);
        BigDecimal percentReturn = totalReturn.multiply(new BigDecimal("100")).divide(INITIAL_CAPITAL, 2, RoundingMode.HALF_UP);
        log.info("   📈 Общая прибыль:         {} ({}%)", totalReturn.setScale(2, RoundingMode.HALF_UP), percentReturn);
        log.info("   📊 Всего сделок:           {}", trades.size());

        long profitableTrades = trades.stream().filter(t -> t.profit.compareTo(BigDecimal.ZERO) > 0).count();
        long losingTrades = trades.stream().filter(t -> t.profit.compareTo(BigDecimal.ZERO) < 0).count();
        log.info("   🟢 Прибыльных сделок:     {}", profitableTrades);
        log.info("   🔴 Убыточных сделок:      {}", losingTrades);
        log.info("   📊 Win rate:              {}%", (trades.isEmpty() ? 0 : profitableTrades * 100 / trades.size()));

        // ← НОВОЕ: информация о последней свече в консоль
        if (lastCandleTime != null) {
            log.info("   🕐 Последняя свеча:       {}", lastCandleTime.format(DateTimeFormatter.ofPattern("yyyy-MM-dd HH:mm:ss")));
        }

        if (isBankrupt) {
            log.info("   💀 БАНКРОТСТВО на дате:   {}", bankruptcyDate);
        }
        log.info(separator);
    }

    // ==================== ВНУТРЕННИЕ КЛАССЫ ====================

    private static class Position {
        final String symbol;
        final String type;
        final BigDecimal entryPrice;
        final String entryDate;
        final BigDecimal size;

        Position(String symbol, String type, BigDecimal entryPrice, String entryDate, BigDecimal size) {
            this.symbol = symbol;
            this.type = type;
            this.entryPrice = entryPrice;
            this.entryDate = entryDate;
            this.size = size;
        }
    }

    private static class Trade {
        String symbol;
        String type;
        BigDecimal entryPrice;
        BigDecimal exitPrice;
        BigDecimal profit;
        String date;
        BigDecimal size;
    }
}