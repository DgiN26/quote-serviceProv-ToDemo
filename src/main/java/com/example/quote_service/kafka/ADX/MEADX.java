// Файл: MEADX.java
// Путь: com.example.quote_service.kafka.ADX.MEADX

package com.example.quote_service.kafka.ADX;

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
import java.math.BigDecimal;
import java.math.RoundingMode;
import java.nio.file.Paths;
import java.time.Duration;
import java.time.LocalDate;
import java.time.LocalDateTime;
import java.time.format.DateTimeFormatter;
import java.util.*;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.atomic.AtomicLong;

/**
 * MEADX - Минутный исполнитель для стратегии ADX
 *
 * ВЕРСИЯ 2.0: ИСПОЛЬЗУЕТ КОМБИНИРОВАННЫЕ СИГНАЛЫ (ДНЕВНЫЕ + НЕДЕЛЬНЫЕ)
 *
 * ЧТО ДЕЛАЕТ:
 * - Читает отсортированные минуты из "quotes_sorted"
 * - Загружает комбинированные уровни ADX из "LCADX"
 * - Принимает торговые решения на основе ADX фильтрации
 *
 * КЛАССИЧЕСКАЯ СТРАТЕГИЯ ADX (по Мерфи/Уайлдеру):
 * 1. НЕДЕЛЬНЫЙ ADX > 25 → сильный глобальный тренд
 * 2. ДНЕВНОЙ ADX > 25 → можно входить
 * 3. НЕДЕЛЬНЫЙ +DI > -DI → глобальный тренд вверх → только LONG
 * 4. НЕДЕЛЬНЫЙ -DI > +DI → глобальный тренд вниз → только SHORT
 *
 * Вход: сигнал из LCADX (combined_signal = STRONG_BUY / STRONG_SELL)
 *
 * ВЫХОД: при завершении работы ВСЕ позиции конвертируются в капитал
 *        по последней известной цене (closeAllPositions в shutdown)
 */
//@Component
public class MEADX {

    private static final Logger log = LoggerFactory.getLogger(MEADX.class);

    // ================================================
    // НАСТРОЙКИ СТРАТЕГИИ ADX
    // ================================================

    // Сигналы
    private static final boolean ENABLE_WEEKLY_FILTER = true;      // Использовать недельный ADX
    private static final boolean ENABLE_STRONG_SIGNALS_ONLY = true; // Только STRONG_BUY/STRONG_SELL

    // Параметры входа
    private static final boolean ENTRY_AT_FIRST_MINUTE = true;     // Вход в 10:00

    // Управление капиталом
    private static final BigDecimal INITIAL_CAPITAL = new BigDecimal("1000000");
    private static final BigDecimal POSITION_SIZE_PERCENT = new BigDecimal("0.05");
    private static final BigDecimal STOP_LOSS_PERCENT = new BigDecimal("0.05");
    private static final int MAX_HOLDING_DAYS = 0;

    // ================================================
    // KAFKA КОНФИГУРАЦИЯ
    // ================================================

    private static final String QUOTES_SORTED_TOPIC = "quotes_sorted";
    private static final String LEVELS_TOPIC = "LCADX";

    private static final String REPORT_FILE = "logs/adx_report.txt";
    private static final String TRADES_LOG_FILE = "logs/adx_trades.txt";

    @Value("${spring.kafka.bootstrap-servers:localhost:9092}")
    private String bootstrapServers;

    private final ObjectMapper objectMapper = new ObjectMapper()
            .registerModule(new JavaTimeModule())
            .disable(SerializationFeature.WRITE_DATES_AS_TIMESTAMPS);

    // Хранилище уровней ADX: Map<symbol, Map<date, ADXLevel>>
    private final Map<String, Map<String, ADXLevel>> levelsStore = new ConcurrentHashMap<>();

    private BigDecimal currentCapital = INITIAL_CAPITAL;
    private BigDecimal maxCapital = INITIAL_CAPITAL;
    private BigDecimal minCapital = INITIAL_CAPITAL;

    private final List<Trade> trades = new ArrayList<>();
    private final Map<String, Position> openPositions = new ConcurrentHashMap<>();

    private final AtomicLong minutesProcessed = new AtomicLong(0);
    private final AtomicLong longSignals = new AtomicLong(0);
    private final AtomicLong shortSignals = new AtomicLong(0);
    private final AtomicLong signalsFiltered = new AtomicLong(0);
    private final AtomicLong stopLossExecuted = new AtomicLong(0);
    private final AtomicLong minutesSkippedNoLevels = new AtomicLong(0);

    private LocalDateTime startTime;
    private LocalDateTime endTime;
    private LocalDateTime lastProcessedMinute;
    private boolean isBankrupt = false;
    private String bankruptcyDate = "";

    // Хранилище последних цен для каждого символа (для корректного закрытия)
    private final Map<String, BigDecimal> lastPrices = new ConcurrentHashMap<>();

    @PostConstruct
    public void init() {
        startTime = LocalDateTime.now();
        log.info("📈 ========== ME: ADX СТРАТЕГИЯ v2.0 (НЕДЕЛЬНЫЙ ФИЛЬТР) ==========");
        log.info("📅 Started at: {}", startTime.format(DateTimeFormatter.ofPattern("yyyy-MM-dd HH:mm:ss.SSS")));
        log.info("📋 Quotes topic (sorted): {}", QUOTES_SORTED_TOPIC);
        log.info("📋 Levels topic: {}", LEVELS_TOPIC);
        log.info("");
        log.info("⚙️ ПАРАМЕТРЫ ADX (по Уайлдеру/Мерфи):");
        log.info("   ENABLE_WEEKLY_FILTER = {} (глобальный фильтр)", ENABLE_WEEKLY_FILTER);
        log.info("   ENABLE_STRONG_SIGNALS_ONLY = {} (только сильные сигналы)", ENABLE_STRONG_SIGNALS_ONLY);
        log.info("");
        log.info("💰 КАПИТАЛ:");
        log.info("   Начальный капитал: {}", INITIAL_CAPITAL);
        log.info("   Размер позиции: {}%", POSITION_SIZE_PERCENT.multiply(new BigDecimal("100")));
        log.info("   Стоп-лосс: {}%", STOP_LOSS_PERCENT.multiply(new BigDecimal("100")));
        log.info("");
        log.info("⚠️  ВСЕ ПОЗИЦИИ ЗАКРЫВАЮТСЯ ПРИ ЗАВЕРШЕНИИ (shutdown)!");
        log.info("⚠️  КАПИТАЛ ВОЗВРАЩАЕТСЯ НА СЧЁТ (closeAllPositions)!");

        initTradesLogFile();
        runSimulation();
    }

    private void initTradesLogFile() {
        try {
            new File("logs").mkdirs();
            try (PrintWriter writer = new PrintWriter(new FileWriter(TRADES_LOG_FILE, false))) {
                String separator = "=".repeat(150);
                writer.println(separator);
                writer.println("📊 ЖУРНАЛ СДЕЛОК - СТРАТЕГИЯ ADX v2.0");
                writer.println("📅 Создан: " + LocalDateTime.now().format(DateTimeFormatter.ofPattern("yyyy-MM-dd HH:mm:ss")));
                writer.println("⚙️ Параметры: WEEKLY_FILTER=" + ENABLE_WEEKLY_FILTER +
                        ", STRONG_ONLY=" + ENABLE_STRONG_SIGNALS_ONLY +
                        ", STOP=" + STOP_LOSS_PERCENT.multiply(new BigDecimal("100")) + "%");
                writer.println(separator);
                writer.println();
                writer.printf("%-4s | %-12s | %-6s | %-14s | %-19s | %-19s | %-10s | %-10s | %-12s | %-10s | %-10s | %s%n",
                        "№", "СИМВОЛ", "ТИП", "СИГНАЛ", "ВРЕМЯ ВХОДА", "ВРЕМЯ ВЫХОДА",
                        "ЦЕНА ВХ", "ЦЕНА ВЫХ", "ПРИБЫЛЬ", "ADX", "НЕД.ADX", "ДАТА");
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
            log.info("📥 Шаг 1/2: Загрузка уровней ADX из топика {}...", LEVELS_TOPIC);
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

    private void loadLevels() {
        Properties props = new Properties();
        props.put(ConsumerConfig.BOOTSTRAP_SERVERS_CONFIG, bootstrapServers);
        props.put(ConsumerConfig.GROUP_ID_CONFIG, "adx-loader-" + System.currentTimeMillis());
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

                            ADXLevel level = new ADXLevel();
                            level.date = date;

                            // Дневные показатели
                            level.dailyPlusDI = node.has("daily_plus_di") ? new BigDecimal(node.get("daily_plus_di").asText()) : null;
                            level.dailyMinusDI = node.has("daily_minus_di") ? new BigDecimal(node.get("daily_minus_di").asText()) : null;
                            level.dailyADX = node.has("daily_adx") ? new BigDecimal(node.get("daily_adx").asText()) : null;
                            level.dailyDirection = node.has("daily_direction") ? node.get("daily_direction").asText() : "NEUTRAL";
                            level.dailyStrength = node.has("daily_strength") ? node.get("daily_strength").asText() : "NEUTRAL";

                            // Недельные показатели
                            level.weeklyPlusDI = node.has("weekly_plus_di") ? new BigDecimal(node.get("weekly_plus_di").asText()) : null;
                            level.weeklyMinusDI = node.has("weekly_minus_di") ? new BigDecimal(node.get("weekly_minus_di").asText()) : null;
                            level.weeklyADX = node.has("weekly_adx") ? new BigDecimal(node.get("weekly_adx").asText()) : null;
                            level.weeklyDirection = node.has("weekly_direction") ? node.get("weekly_direction").asText() : "NEUTRAL";
                            level.weeklyStrength = node.has("weekly_strength") ? node.get("weekly_strength").asText() : "NEUTRAL";
                            level.weeklyRecommendation = node.has("weekly_recommendation") ? node.get("weekly_recommendation").asText() : "NEUTRAL";

                            // Комбинированный сигнал
                            level.combinedSignal = node.has("combined_signal") ? node.get("combined_signal").asText() : "NONE";
                            level.canLong = node.has("can_long") && node.get("can_long").asBoolean();
                            level.canShort = node.has("can_short") && node.get("can_short").asBoolean();
                            level.close = node.has("close") ? new BigDecimal(node.get("close").asText()) : null;

                            if (level.dailyADX == null) continue;

                            levelsStore.computeIfAbsent(symbol, k -> new HashMap<>()).put(date, level);
                            levelsLoaded++;
                        } catch (Exception e) {
                            log.debug("Error parsing level: {}", e.getMessage());
                        }
                    }

                    if (levelsLoaded % 1000 == 0) {
                        log.info("   📥 Загружено {} уровней", String.format("%,d", levelsLoaded));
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

    private void processMinutesFromSortedTopic() {
        Properties props = new Properties();
        props.put(ConsumerConfig.BOOTSTRAP_SERVERS_CONFIG, bootstrapServers);
        props.put(ConsumerConfig.GROUP_ID_CONFIG, "me-adx-" + System.currentTimeMillis());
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

                    long processed = minutesProcessed.get();
                    if (processed % 100000 == 0) {
                        long now = System.currentTimeMillis();
                        long elapsed = now - startProcessTime;
                        long minutesPerSecond = processed / Math.max(1, elapsed / 1000);
                        log.info("   📊 Обработано: {} минут, капитал: {}, LONG: {}, SHORT: {}, отфильтровано: {}",
                                String.format("%,d", processed),
                                currentCapital.setScale(2, RoundingMode.HALF_UP),
                                longSignals.get(),
                                shortSignals.get(),
                                signalsFiltered.get());
                        lastLogTime = now;
                    }
                }
            }

            long totalTime = System.currentTimeMillis() - startProcessTime;
            log.info("✅ Обработка завершена. Всего минут: {}, время: {} сек, сделок: {}",
                    String.format("%,d", minutesProcessed.get()), totalTime / 1000, trades.size());
        }
    }

    private void processMinute(String minuteJson) {
        try {
            JsonNode candle = objectMapper.readTree(minuteJson);

            String symbol = candle.has("symbol") ? candle.get("symbol").asText() : null;
            if (symbol == null) return;

            if (!candle.has("close")) return;
            BigDecimal currentPrice = new BigDecimal(candle.get("close").asText());

            String beginStr = candle.has("begin") ? candle.get("begin").asText() : null;
            if (beginStr == null) return;
            LocalDateTime candleTime = LocalDateTime.parse(beginStr,
                    DateTimeFormatter.ofPattern("yyyy-MM-dd HH:mm:ss"));
            lastProcessedMinute = candleTime;
            String currentDateStr = candleTime.toLocalDate().toString();

            // Сохраняем последнюю цену для символа
            lastPrices.put(symbol, currentPrice);

            Map<String, ADXLevel> symbolLevels = levelsStore.get(symbol);
            if (symbolLevels == null || symbolLevels.isEmpty()) {
                minutesSkippedNoLevels.incrementAndGet();
                return;
            }

            ADXLevel yesterdayLevel = null;
            LocalDate yesterdayDate = candleTime.toLocalDate().minusDays(1);
            for (int offset = 1; offset <= 5; offset++) {
                LocalDate checkDate = candleTime.toLocalDate().minusDays(offset);
                ADXLevel level = symbolLevels.get(checkDate.toString());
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

            // Стоп-лосс
            if (position != null) {
                if (checkStopLoss(position, currentPrice, candleTime)) {
                    return;
                }

                if (MAX_HOLDING_DAYS > 0) {
                    long daysHeld = Duration.between(position.openTime, candleTime).toDays();
                    if (daysHeld >= MAX_HOLDING_DAYS) {
                        closeByTimeout(position, currentPrice, candleTime);
                        return;
                    }
                }
            }

            // НЕТ ПОЗИЦИИ - проверяем сигналы
            if (position == null) {
                boolean isEntryTime = !ENTRY_AT_FIRST_MINUTE ||
                        (candleTime.getHour() == 10 && candleTime.getMinute() == 0);

                if (isEntryTime) {
                    BigDecimal positionSize = getPositionSize();
                    if (currentCapital.compareTo(positionSize) >= 0) {

                        boolean shouldEnter = false;
                        String signalType = null;

                        // Проверяем комбинированный сигнал из LCADX
                        if (ENABLE_STRONG_SIGNALS_ONLY) {
                            if ("STRONG_BUY".equals(yesterdayLevel.combinedSignal)) {
                                shouldEnter = true;
                                signalType = "ADX_STRONG_BUY";
                            } else if ("STRONG_SELL".equals(yesterdayLevel.combinedSignal)) {
                                shouldEnter = true;
                                signalType = "ADX_STRONG_SELL";
                            } else {
                                signalsFiltered.incrementAndGet();
                            }
                        } else {
                            // Принимаем и слабые сигналы
                            if (yesterdayLevel.canLong) {
                                shouldEnter = true;
                                signalType = "ADX_BUY";
                            } else if (yesterdayLevel.canShort) {
                                shouldEnter = true;
                                signalType = "ADX_SELL";
                            }
                        }

                        if (shouldEnter && signalType != null) {
                            if (signalType.contains("BUY")) {
                                executeLong(symbol, currentPrice, candleTime, positionSize, yesterdayLevel);
                                longSignals.incrementAndGet();
                                return;
                            } else if (signalType.contains("SELL")) {
                                executeShort(symbol, currentPrice, candleTime, positionSize, yesterdayLevel);
                                shortSignals.incrementAndGet();
                                return;
                            }
                        }
                    }
                }
            }

            // ВЫХОД из позиции (по противоположному сигналу)
            if (position != null) {
                LocalDate currentDate = candleTime.toLocalDate();
                ADXLevel todayLevel = symbolLevels.get(currentDate.toString());

                if (todayLevel != null) {
                    // Выход при смене комбинированного сигнала
                    if (position.type.equals("LONG") &&
                            ("STRONG_SELL".equals(todayLevel.combinedSignal) || "AVOID".equals(todayLevel.combinedSignal))) {
                        closeLong(position, currentPrice, candleTime, "SIGNAL_REVERSAL");
                        return;
                    }
                    if (position.type.equals("SHORT") &&
                            ("STRONG_BUY".equals(todayLevel.combinedSignal) || "AVOID".equals(todayLevel.combinedSignal))) {
                        closeShort(position, currentPrice, candleTime, "SIGNAL_REVERSAL");
                        return;
                    }
                }
            }

        } catch (Exception e) {
            log.debug("Error processing minute: {}", e.getMessage());
        }
    }

    private BigDecimal getPositionSize() {
        return currentCapital.multiply(POSITION_SIZE_PERCENT).setScale(2, RoundingMode.HALF_UP);
    }

    private boolean checkStopLoss(Position position, BigDecimal currentPrice, LocalDateTime time) {
        if (position.type.equals("LONG")) {
            BigDecimal stopPrice = position.entryPrice.multiply(BigDecimal.ONE.subtract(STOP_LOSS_PERCENT));
            if (currentPrice.compareTo(stopPrice) <= 0) {
                BigDecimal lossAmount = position.size.multiply(
                        position.entryPrice.subtract(currentPrice).divide(position.entryPrice, 4, RoundingMode.HALF_UP)
                );
                currentCapital = currentCapital.add(position.size).add(lossAmount);
                recordTrade(position.symbol, "LONG", position.entryPrice, currentPrice, lossAmount,
                        time.toLocalDate().toString(), position.size, position.openTime, time,
                        position.dailyADX, position.weeklyADX, "STOP_LOSS");
                openPositions.remove(position.symbol);
                updateCapitalStats();
                stopLossExecuted.incrementAndGet();
                return true;
            }
        } else if (position.type.equals("SHORT")) {
            BigDecimal stopPrice = position.entryPrice.multiply(BigDecimal.ONE.add(STOP_LOSS_PERCENT));
            if (currentPrice.compareTo(stopPrice) >= 0) {
                BigDecimal lossAmount = position.size.multiply(
                        currentPrice.subtract(position.entryPrice).divide(position.entryPrice, 4, RoundingMode.HALF_UP)
                );
                currentCapital = currentCapital.add(position.size).add(lossAmount);
                recordTrade(position.symbol, "SHORT", position.entryPrice, currentPrice, lossAmount,
                        time.toLocalDate().toString(), position.size, position.openTime, time,
                        position.dailyADX, position.weeklyADX, "STOP_LOSS");
                openPositions.remove(position.symbol);
                updateCapitalStats();
                stopLossExecuted.incrementAndGet();
                return true;
            }
        }
        return false;
    }

    private void closeByTimeout(Position position, BigDecimal currentPrice, LocalDateTime time) {
        BigDecimal profit;
        if (position.type.equals("LONG")) {
            BigDecimal profitPercent = currentPrice.subtract(position.entryPrice).divide(position.entryPrice, 4, RoundingMode.HALF_UP);
            profit = position.size.multiply(profitPercent);
            currentCapital = currentCapital.add(position.size).add(profit);
        } else {
            BigDecimal profitPercent = position.entryPrice.subtract(currentPrice).divide(position.entryPrice, 4, RoundingMode.HALF_UP);
            profit = position.size.multiply(profitPercent);
            currentCapital = currentCapital.add(position.size).add(profit);
        }
        recordTrade(position.symbol, position.type, position.entryPrice, currentPrice, profit,
                time.toLocalDate().toString(), position.size, position.openTime, time,
                position.dailyADX, position.weeklyADX, "TIMEOUT");
        openPositions.remove(position.symbol);
        updateCapitalStats();
    }

    private void executeLong(String symbol, BigDecimal price, LocalDateTime time, BigDecimal size, ADXLevel level) {
        openPositions.put(symbol, new Position(symbol, "LONG", price, size, time, level.dailyADX, level.weeklyADX));
        currentCapital = currentCapital.subtract(size);
        updateCapitalStats();
        log.info("🔵 LONG {} [Дневной ADX={}, Недельный ADX={}]: цена={}, размер={}, капитал={}",
                symbol,
                level.dailyADX.setScale(2, RoundingMode.HALF_UP),
                level.weeklyADX != null ? level.weeklyADX.setScale(2, RoundingMode.HALF_UP) : "N/A",
                price, size, currentCapital.setScale(2, RoundingMode.HALF_UP));
    }

    private void executeShort(String symbol, BigDecimal price, LocalDateTime time, BigDecimal size, ADXLevel level) {
        openPositions.put(symbol, new Position(symbol, "SHORT", price, size, time, level.dailyADX, level.weeklyADX));
        currentCapital = currentCapital.subtract(size);
        updateCapitalStats();
        log.info("🔴 SHORT {} [Дневной ADX={}, Недельный ADX={}]: цена={}, размер={}, капитал={}",
                symbol,
                level.dailyADX.setScale(2, RoundingMode.HALF_UP),
                level.weeklyADX != null ? level.weeklyADX.setScale(2, RoundingMode.HALF_UP) : "N/A",
                price, size, currentCapital.setScale(2, RoundingMode.HALF_UP));
    }

    private void closeLong(Position position, BigDecimal price, LocalDateTime time, String reason) {
        BigDecimal profitPercent = price.subtract(position.entryPrice).divide(position.entryPrice, 4, RoundingMode.HALF_UP);
        BigDecimal profitAmount = position.size.multiply(profitPercent);
        currentCapital = currentCapital.add(position.size).add(profitAmount);
        recordTrade(position.symbol, "LONG", position.entryPrice, price, profitAmount,
                time.toLocalDate().toString(), position.size, position.openTime, time,
                position.dailyADX, position.weeklyADX, reason);
        openPositions.remove(position.symbol);
        updateCapitalStats();
    }

    private void closeShort(Position position, BigDecimal price, LocalDateTime time, String reason) {
        BigDecimal profitPercent = position.entryPrice.subtract(price).divide(position.entryPrice, 4, RoundingMode.HALF_UP);
        BigDecimal profitAmount = position.size.multiply(profitPercent);
        currentCapital = currentCapital.add(position.size).add(profitAmount);
        recordTrade(position.symbol, "SHORT", position.entryPrice, price, profitAmount,
                time.toLocalDate().toString(), position.size, position.openTime, time,
                position.dailyADX, position.weeklyADX, reason);
        openPositions.remove(position.symbol);
        updateCapitalStats();
    }

    private void recordTrade(String symbol, String type, BigDecimal entryPrice, BigDecimal exitPrice,
                             BigDecimal profit, String date, BigDecimal size,
                             LocalDateTime buyTime, LocalDateTime sellTime,
                             BigDecimal dailyADX, BigDecimal weeklyADX, String reason) {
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
        trade.dailyADX = dailyADX != null ? dailyADX : BigDecimal.ZERO;
        trade.weeklyADX = weeklyADX != null ? weeklyADX : BigDecimal.ZERO;
        trade.reason = reason;
        trades.add(trade);

        try (PrintWriter writer = new PrintWriter(new FileWriter(TRADES_LOG_FILE, true))) {
            String buyTimeStr = buyTime != null ? formatTime(buyTime) : "N/A";
            String sellTimeStr = sellTime != null ? formatTime(sellTime) : "OPEN";
            String dailyADXStr = trade.dailyADX.compareTo(BigDecimal.ZERO) != 0 ? trade.dailyADX.setScale(2, RoundingMode.HALF_UP).toString() : "N/A";
            String weeklyADXStr = trade.weeklyADX.compareTo(BigDecimal.ZERO) != 0 ? trade.weeklyADX.setScale(2, RoundingMode.HALF_UP).toString() : "N/A";

            writer.printf("%-4d | %-12s | %-6s | %-14s | %-19s | %-19s | %-10.2f | %-10.2f | %+12.2f | %-10s | %-10s | %s%n",
                    trade.id, trade.symbol, trade.type, trade.reason, buyTimeStr, sellTimeStr,
                    trade.entryPrice, trade.exitPrice, trade.profit, dailyADXStr, weeklyADXStr, trade.date);
            writer.flush();
        } catch (Exception e) {
            log.error("Failed to write trade to log: {}", e.getMessage());
        }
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

    /**
     * Получает последнюю цену для символа из кэша
     */
    private BigDecimal getLastPriceForSymbol(String symbol) {
        return lastPrices.get(symbol);
    }

    /**
     * Конвертирует все открытые позиции в капитал по последней известной цене
     */
    private void closeAllPositions() {
        if (openPositions.isEmpty()) {
            log.info("🔒 Нет открытых позиций для конвертации");
            return;
        }

        log.info("🔒 Конвертация {} открытых позиций в капитал по последней цене...", openPositions.size());
        LocalDateTime now = LocalDateTime.now();

        for (Map.Entry<String, Position> entry : openPositions.entrySet()) {
            Position position = entry.getValue();

            // Получаем последнюю известную цену для символа
            BigDecimal finalPrice = getLastPriceForSymbol(position.symbol);

            if (finalPrice == null) {
                // Если цену не нашли, используем цену входа (безубыток)
                finalPrice = position.entryPrice;
                log.warn("   ⚠️ Не найдена последняя цена для {}, использую цену входа {}", position.symbol, finalPrice);
            }

            BigDecimal profit;
            if (position.type.equals("LONG")) {
                profit = position.size.multiply(
                        finalPrice.subtract(position.entryPrice).divide(position.entryPrice, 4, RoundingMode.HALF_UP)
                );
            } else { // SHORT
                profit = position.size.multiply(
                        position.entryPrice.subtract(finalPrice).divide(position.entryPrice, 4, RoundingMode.HALF_UP)
                );
            }

            currentCapital = currentCapital.add(position.size).add(profit);

            recordTrade(position.symbol, position.type, position.entryPrice, finalPrice, profit,
                    now.toLocalDate().toString(), position.size, position.openTime, now,
                    position.dailyADX, position.weeklyADX, "FORCED_CLOSE");

            log.info("   💰 Конвертация {} {}: вход={}, финал={}, прибыль={}, капитал после={}",
                    position.symbol, position.type,
                    position.entryPrice, finalPrice,
                    profit.setScale(2, RoundingMode.HALF_UP),
                    currentCapital.setScale(2, RoundingMode.HALF_UP));
        }

        openPositions.clear();
        updateCapitalStats();

        log.info("✅ Все позиции конвертированы. Итоговый капитал: {}",
                currentCapital.setScale(2, RoundingMode.HALF_UP));
    }

    @PreDestroy
    public void shutdown() {
        log.info("🛑 Завершение работы MEADX v2.0...");

        // КЛЮЧЕВОЕ: закрываем все позиции и возвращаем деньги на счёт
        if (!openPositions.isEmpty()) {
            closeAllPositions();
        }

        endTime = LocalDateTime.now();
        saveReport();
        printReport();
        log.info("📁 Журнал сделок: {}", Paths.get(TRADES_LOG_FILE).toAbsolutePath());
        log.info("💰 ИТОГОВЫЙ КАПИТАЛ ВОЗВРАЩЁН НА СЧЁТ: {}", currentCapital.setScale(2, RoundingMode.HALF_UP));
    }

    private void saveReport() {
        try {
            new File("logs").mkdirs();
            try (PrintWriter writer = new PrintWriter(new FileWriter(REPORT_FILE, false))) {
                String separator = "=".repeat(80);
                writer.println(separator);
                writer.println("📈 СТРАТЕГИЯ ADX v2.0 - ОТЧЁТ");
                writer.println(separator);
                writer.println("📅 Отчёт создан: " + LocalDateTime.now().format(DateTimeFormatter.ofPattern("yyyy-MM-dd HH:mm:ss")));
                writer.println();
                writer.println("💰 КАПИТАЛ:");
                writer.println("   Начальный капитал:     " + INITIAL_CAPITAL.setScale(2, RoundingMode.HALF_UP));
                writer.println("   Финальный капитал:     " + currentCapital.setScale(2, RoundingMode.HALF_UP));
                BigDecimal totalReturn = currentCapital.subtract(INITIAL_CAPITAL);
                BigDecimal percentReturn = totalReturn.multiply(new BigDecimal("100")).divide(INITIAL_CAPITAL, 2, RoundingMode.HALF_UP);
                writer.println("   Общая прибыль:         " + totalReturn.setScale(2, RoundingMode.HALF_UP) + " (" + percentReturn + "%)");
                writer.println("   Максимальный капитал:  " + maxCapital.setScale(2, RoundingMode.HALF_UP));
                writer.println("   Минимальный капитал:   " + minCapital.setScale(2, RoundingMode.HALF_UP));
                writer.println();
                writer.println("📊 СТАТИСТИКА:");
                writer.println("   Обработано минут:      " + String.format("%,d", minutesProcessed.get()));
                writer.println("   Сигналов LONG:          " + longSignals.get());
                writer.println("   Сигналов SHORT:         " + shortSignals.get());
                writer.println("   Отфильтровано:          " + signalsFiltered.get());
                writer.println("   Стоп-лосс сработал:    " + stopLossExecuted.get());
                writer.println("   Всего сделок:          " + trades.size());
                long profitable = trades.stream().filter(t -> t.profit.compareTo(BigDecimal.ZERO) > 0).count();
                writer.println("   Win rate:              " + (trades.isEmpty() ? 0 : profitable * 100 / trades.size()) + "%");
                writer.println();
                writer.println("⚙️ ПАРАМЕТРЫ СТРАТЕГИИ:");
                writer.println("   ENABLE_WEEKLY_FILTER:   " + ENABLE_WEEKLY_FILTER);
                writer.println("   ENABLE_STRONG_SIGNALS_ONLY: " + ENABLE_STRONG_SIGNALS_ONLY);
                writer.println("   STOP_LOSS:             " + STOP_LOSS_PERCENT.multiply(new BigDecimal("100")) + "%");
                writer.println(separator);
            }
        } catch (Exception e) {
            log.error("Failed to save report: {}", e.getMessage());
        }
    }

    private void printReport() {
        String separator = "=".repeat(80);
        log.info(separator);
        log.info("📈 СТРАТЕГИЯ ADX v2.0 - ИТОГИ");
        log.info(separator);
        log.info("   Начальный капитал:     {}", INITIAL_CAPITAL.setScale(2, RoundingMode.HALF_UP));
        log.info("   Финальный капитал:     {}", currentCapital.setScale(2, RoundingMode.HALF_UP));
        BigDecimal totalReturn = currentCapital.subtract(INITIAL_CAPITAL);
        BigDecimal percentReturn = totalReturn.multiply(new BigDecimal("100")).divide(INITIAL_CAPITAL, 2, RoundingMode.HALF_UP);
        log.info("   Общая прибыль:         {} ({}%)", totalReturn.setScale(2, RoundingMode.HALF_UP), percentReturn);
        log.info("   Всего сделок:          {}", trades.size());
        long profitable = trades.stream().filter(t -> t.profit.compareTo(BigDecimal.ZERO) > 0).count();
        log.info("   Win rate:              {}%", (trades.isEmpty() ? 0 : profitable * 100 / trades.size()));
        if (isBankrupt) log.info("   💀 БАНКРОТСТВО на дате: {}", bankruptcyDate);
        log.info(separator);
        log.info("💰 ДЕНЬГИ ВОЗВРАЩЕНЫ НА СЧЁТ: {}", currentCapital.setScale(2, RoundingMode.HALF_UP));
    }

    // ==================== ВНУТРЕННИЕ КЛАССЫ ====================

    private static class ADXLevel {
        String date;
        BigDecimal dailyPlusDI;
        BigDecimal dailyMinusDI;
        BigDecimal dailyADX;
        String dailyDirection;
        String dailyStrength;

        BigDecimal weeklyPlusDI;
        BigDecimal weeklyMinusDI;
        BigDecimal weeklyADX;
        String weeklyDirection;
        String weeklyStrength;
        String weeklyRecommendation;

        String combinedSignal;
        boolean canLong;
        boolean canShort;
        BigDecimal close;
    }

    private static class Position {
        final String symbol;
        final String type;
        final BigDecimal entryPrice;
        final BigDecimal size;
        final LocalDateTime openTime;
        final BigDecimal dailyADX;
        final BigDecimal weeklyADX;

        Position(String symbol, String type, BigDecimal entryPrice, BigDecimal size,
                 LocalDateTime openTime, BigDecimal dailyADX, BigDecimal weeklyADX) {
            this.symbol = symbol;
            this.type = type;
            this.entryPrice = entryPrice;
            this.size = size;
            this.openTime = openTime;
            this.dailyADX = dailyADX;
            this.weeklyADX = weeklyADX;
        }
    }

    private static class Trade {
        int id;
        String symbol;
        String type;
        BigDecimal entryPrice;
        BigDecimal exitPrice;
        BigDecimal profit;
        String date;
        BigDecimal size;
        LocalDateTime buyTime;
        LocalDateTime sellTime;
        BigDecimal dailyADX;
        BigDecimal weeklyADX;
        String reason;
    }
}