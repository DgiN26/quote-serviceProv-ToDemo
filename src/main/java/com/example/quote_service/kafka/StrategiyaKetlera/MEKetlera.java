// Файл: MEKetlera.java
// Путь: com.example.quote_service.kafka.StrategiyaKetlera.MEKetlera

package com.example.quote_service.kafka.StrategiyaKetlera;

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
 * MEKetlera - Минутный исполнитель сигналов для стратегии Каналов Кельтнера
 *
 * ЧТО ДЕЛАЕТ:
 * - Читает отсортированные минуты из топика "quotes_sorted"
 * - Загружает уровни Кельтнера из топика "LCKetlera" (включая ATR)
 * - На каждой минуте проверяет сигналы и управляет позициями
 *
 * КЛЮЧЕВОЕ ОТЛИЧИЕ ОТ БОЛЛИНДЖЕРА:
 * - ДОБАВЛЕН ГЭП-СИГНАЛ (вход при сильном гэпе через полосу)
 * - ATR используется для оценки силы гэпа
 *
 * ТИПЫ СИГНАЛОВ:
 * 1. КЛАССИЧЕСКИЙ: вчера close за полосой → вход в 10:00
 * 2. ГЭП-СИГНАЛ: сегодня open через полосу → оценка силы через ATR
 */
//@Component
public class MEKetlera {

    private static final Logger log = LoggerFactory.getLogger(MEKetlera.class);

    // ================================================
    // НАСТРОЙКИ СТРАТЕГИИ КЕЛЬТНЕРА
    // ================================================

    // ПАРАМЕТРЫ ВХОДА
    private static final boolean ENTRY_ONLY_IF_OUTSIDE_BANDS = true;   // Классика: вход только если цена за полосой на первой минуте
    private static final boolean ENABLE_GAP_SIGNALS = true;            // ← НОВОЕ: включаем гэп-сигналы!

    // ПАРАМЕТРЫ ГЭП-СИГНАЛОВ
    private static final double GAP_STRONG_THRESHOLD = 1.5;    // Гэп > 1.5×ATR → сильный, вход по тренду
    private static final double GAP_WEAK_THRESHOLD = 0.5;      // Гэп < 0.5×ATR → слабый, вход против тренда

    // ПАРАМЕТРЫ ВЫХОДА
    private static final boolean EXIT_AT_MIDDLE_BAND = true;            // Выход при касании средней линии
    private static final int MAX_HOLDING_DAYS = 0;                      // 0 = без ограничения

    // УПРАВЛЕНИЕ КАПИТАЛОМ
    private static final BigDecimal INITIAL_CAPITAL = new BigDecimal("1000000");
    private static final BigDecimal POSITION_SIZE_PERCENT = new BigDecimal("0.50");

    // СТОП-ЛОСС
    private static final double STOP_LOSS_ATR_MULTIPLIER = 1.5;

    // ================================================
    // KAFKA КОНФИГУРАЦИЯ
    // ================================================

    private static final String QUOTES_SORTED_TOPIC = "quotes_sorted";
    private static final String LEVELS_TOPIC = "LCKetlera";

    private static final String REPORT_FILE = "logs/keltner_report.txt";
    private static final String TRADES_LOG_FILE = "logs/keltner_trades.txt";

    @Value("${spring.kafka.bootstrap-servers:localhost:9092}")
    private String bootstrapServers;

    private final ObjectMapper objectMapper = new ObjectMapper()
            .registerModule(new JavaTimeModule())
            .disable(SerializationFeature.WRITE_DATES_AS_TIMESTAMPS);

    // Хранилище уровней Кельтнера: Map<symbol, Map<date, KeltnerLevel>>
    private final Map<String, Map<String, KeltnerLevel>> levelsStore = new ConcurrentHashMap<>();

    // Торговая статистика
    private BigDecimal currentCapital = INITIAL_CAPITAL;
    private BigDecimal maxCapital = INITIAL_CAPITAL;
    private BigDecimal minCapital = INITIAL_CAPITAL;

    private final List<Trade> trades = new ArrayList<>();
    private final Map<String, Position> openPositions = new ConcurrentHashMap<>();

    private final AtomicLong minutesProcessed = new AtomicLong(0);
    private final AtomicLong classicSignalsExecuted = new AtomicLong(0);  // ← НОВОЕ: классические сигналы
    private final AtomicLong gapSignalsExecuted = new AtomicLong(0);      // ← НОВОЕ: гэп-сигналы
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
        log.info("📈 ========== ME: КАНАЛЫ КЕЛЬТНЕРА (KELTNER CHANNELS + GAP SIGNALS) ==========");
        log.info("📅 Started at: {}", startTime.format(DateTimeFormatter.ofPattern("yyyy-MM-dd HH:mm:ss.SSS")));
        log.info("📋 Quotes topic (sorted): {}", QUOTES_SORTED_TOPIC);
        log.info("📋 Levels topic: {}", LEVELS_TOPIC);
        log.info("");
        log.info("⚙️ ПАРАМЕТРЫ ВХОДА:");
        log.info("   ENTRY_ONLY_IF_OUTSIDE_BANDS = {}", ENTRY_ONLY_IF_OUTSIDE_BANDS);
        log.info("   ENABLE_GAP_SIGNALS = {} ← НОВОЕ! Ловим гэпы", ENABLE_GAP_SIGNALS);
        log.info("   GAP_STRONG_THRESHOLD = {} × ATR (вход по тренду)", GAP_STRONG_THRESHOLD);
        log.info("   GAP_WEAK_THRESHOLD = {} × ATR (вход против тренда)", GAP_WEAK_THRESHOLD);
        log.info("");
        log.info("⚙️ ПАРАМЕТРЫ ВЫХОДА:");
        log.info("   EXIT_AT_MIDDLE_BAND = {}", EXIT_AT_MIDDLE_BAND);
        log.info("   MAX_HOLDING_DAYS = {}", MAX_HOLDING_DAYS);
        log.info("");
        log.info("💰 УПРАВЛЕНИЕ КАПИТАЛОМ:");
        log.info("   Начальный капитал: {}", INITIAL_CAPITAL);
        log.info("   Размер позиции: {}%", POSITION_SIZE_PERCENT.multiply(new BigDecimal("100")));
        log.info("   Стоп-лосс: {} × ATR", STOP_LOSS_ATR_MULTIPLIER);

        initTradesLogFile();
        runSimulation();
    }

    private void initTradesLogFile() {
        try {
            new File("logs").mkdirs();
            try (PrintWriter writer = new PrintWriter(new FileWriter(TRADES_LOG_FILE, false))) {
                String separator = "=".repeat(160);
                writer.println(separator);
                writer.println("📊 ЖУРНАЛ СДЕЛОК - СТРАТЕГИЯ КАНАЛОВ КЕЛЬТНЕРА (С ГЭП-СИГНАЛАМИ)");
                writer.println("📅 Создан: " + LocalDateTime.now().format(DateTimeFormatter.ofPattern("yyyy-MM-dd HH:mm:ss")));
                writer.println("⚙️ Параметры: ENTRY_OUTSIDE=" + ENTRY_ONLY_IF_OUTSIDE_BANDS +
                        ", GAP_SIGNALS=" + ENABLE_GAP_SIGNALS +
                        ", EXIT_MIDDLE=" + EXIT_AT_MIDDLE_BAND +
                        ", STOP_ATR=" + STOP_LOSS_ATR_MULTIPLIER);
                writer.println(separator);
                writer.println();
                writer.printf("%-4s | %-12s | %-6s | %-8s | %-19s | %-19s | %-10s | %-10s | %-12s | %-10s | %s%n",
                        "№", "СИМВОЛ", "ТИП", "СИГНАЛ", "ВРЕМЯ ВХОДА", "ВРЕМЯ ВЫХОДА",
                        "ЦЕНА ВХ", "ЦЕНА ВЫХ", "ПРИБЫЛЬ", "ATR", "ДАТА");
                writer.println("-".repeat(160));
                writer.flush();
            }
            log.info("📁 Файл лога сделок создан: {}", TRADES_LOG_FILE);
        } catch (Exception e) {
            log.error("Failed to create trades log file: {}", e.getMessage());
        }
    }

    private void runSimulation() {
        try {
            log.info("📥 Шаг 1/2: Загрузка уровней Кельтнера из топика {}...", LEVELS_TOPIC);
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
        props.put(ConsumerConfig.GROUP_ID_CONFIG, "keltner-loader-" + System.currentTimeMillis());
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

                            KeltnerLevel level = new KeltnerLevel();
                            level.date = date;
                            level.upperBand = node.has("upper_band") ? new BigDecimal(node.get("upper_band").asText()) : null;
                            level.middleBand = node.has("middle_band") ? new BigDecimal(node.get("middle_band").asText()) : null;
                            level.lowerBand = node.has("lower_band") ? new BigDecimal(node.get("lower_band").asText()) : null;
                            level.close = node.has("close") ? new BigDecimal(node.get("close").asText()) : null;
                            level.atr = node.has("atr") ? new BigDecimal(node.get("atr").asText()) : null;

                            if (level.upperBand == null || level.middleBand == null || level.lowerBand == null) continue;
                            if (level.atr == null) level.atr = BigDecimal.ZERO;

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
                log.warn("   ⚠️ Убедитесь, что LCKetlera запущен и обработал дневные свечи");
            } else {
                log.info("   ✅ Загружено {} уровней", String.format("%,d", levelsLoaded));
            }
        }
    }

    private void processMinutesFromSortedTopic() {
        Properties props = new Properties();
        props.put(ConsumerConfig.BOOTSTRAP_SERVERS_CONFIG, bootstrapServers);
        props.put(ConsumerConfig.GROUP_ID_CONFIG, "me-keltner-" + System.currentTimeMillis());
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
                        log.info("   📊 Обработано: {} минут ({} мин/сек), капитал: {}, классич: {}, гэп: {}, открыто: {}",
                                String.format("%,d", processed),
                                String.format("%,d", minutesPerSecond),
                                currentCapital.setScale(2, RoundingMode.HALF_UP),
                                classicSignalsExecuted.get(),
                                gapSignalsExecuted.get(),
                                openPositions.size());
                        lastLogTime = now;
                    }
                }
            }

            long totalTime = System.currentTimeMillis() - startProcessTime;
            log.info("✅ Обработка завершена. Всего минут: {}, время: {} сек, классич сигналов: {}, гэп-сигналов: {}",
                    String.format("%,d", minutesProcessed.get()),
                    totalTime / 1000,
                    classicSignalsExecuted.get(),
                    gapSignalsExecuted.get());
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

            Map<String, KeltnerLevel> symbolLevels = levelsStore.get(symbol);
            if (symbolLevels == null || symbolLevels.isEmpty()) {
                minutesSkippedNoLevels.incrementAndGet();
                return;
            }

            KeltnerLevel todayLevel = symbolLevels.get(currentDateStr);
            if (todayLevel == null) {
                minutesSkippedNoLevels.incrementAndGet();
                return;
            }

            LocalDate yesterdayDate = candleTime.toLocalDate().minusDays(1);
            KeltnerLevel yesterdayLevel = symbolLevels.get(yesterdayDate.toString());

            Position position = openPositions.get(symbol);

            // Стоп-лосс
            if (position != null) {
                if (checkStopLoss(position, currentPrice, candleTime, todayLevel)) {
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

            // НЕТ ПОЗИЦИИ — проверяем сигналы
            if (position == null) {
                BigDecimal positionSize = getPositionSize();
                if (currentCapital.compareTo(positionSize) >= 0) {

                    // ================================================
                    // 1. КЛАССИЧЕСКИЙ СИГНАЛ (по вчерашнему close)
                    // ================================================
                    if (yesterdayLevel != null) {
                        if (isLongSignal(yesterdayLevel, candleTime, currentPrice)) {
                            executeLong(symbol, currentPrice, candleTime, positionSize, "CLASSIC");
                            return;
                        }
                        if (isShortSignal(yesterdayLevel, candleTime, currentPrice)) {
                            executeShort(symbol, currentPrice, candleTime, positionSize, "CLASSIC");
                            return;
                        }
                    }

                    // ================================================
                    // 2. ГЭП-СИГНАЛ (НОВЫЙ!) — вход на первой минуте при сильном гэпе
                    // ================================================
                    if (ENABLE_GAP_SIGNALS && yesterdayLevel != null) {
                        boolean isFirstMinute = candleTime.getHour() == 10 && candleTime.getMinute() == 0;

                        if (isFirstMinute) {
                            // Гэп вверх через upper_band
                            if (currentPrice.compareTo(yesterdayLevel.upperBand) > 0) {
                                BigDecimal gapSize = currentPrice.subtract(yesterdayLevel.close != null ?
                                        yesterdayLevel.close : yesterdayLevel.middleBand);
                                BigDecimal gapRatio = gapSize.divide(yesterdayLevel.atr, 4, RoundingMode.HALF_UP);

                                if (gapRatio.compareTo(BigDecimal.valueOf(GAP_STRONG_THRESHOLD)) > 0) {
                                    // Сильный гэп > 1.5 ATR → вход LONG (тренд продолжится)
                                    executeLong(symbol, currentPrice, candleTime, positionSize, "GAP_STRONG_UP");
                                    return;
                                } else if (gapRatio.compareTo(BigDecimal.valueOf(GAP_WEAK_THRESHOLD)) < 0) {
                                    // Слабый гэп < 0.5 ATR → вход SHORT (откат)
                                    executeShort(symbol, currentPrice, candleTime, positionSize, "GAP_WEAK_UP");
                                    return;
                                }
                            }

                            // Гэп вниз через lower_band
                            if (currentPrice.compareTo(yesterdayLevel.lowerBand) < 0) {
                                BigDecimal gapSize = yesterdayLevel.close != null ?
                                        yesterdayLevel.close.subtract(currentPrice) : yesterdayLevel.middleBand.subtract(currentPrice);
                                BigDecimal gapRatio = gapSize.divide(yesterdayLevel.atr, 4, RoundingMode.HALF_UP);

                                if (gapRatio.compareTo(BigDecimal.valueOf(GAP_STRONG_THRESHOLD)) > 0) {
                                    // Сильный гэп вниз > 1.5 ATR → вход SHORT
                                    executeShort(symbol, currentPrice, candleTime, positionSize, "GAP_STRONG_DOWN");
                                    return;
                                } else if (gapRatio.compareTo(BigDecimal.valueOf(GAP_WEAK_THRESHOLD)) < 0) {
                                    // Слабый гэп вниз → вход LONG (откат вверх)
                                    executeLong(symbol, currentPrice, candleTime, positionSize, "GAP_WEAK_DOWN");
                                    return;
                                }
                            }
                        }
                    }
                }
            }

            // ВЫХОД из позиции
            if (position != null && todayLevel != null) {
                if (position.type.equals("LONG") && isLongExitCondition(todayLevel, currentPrice)) {
                    closeLong(position, currentPrice, candleTime);
                    return;
                }
                if (position.type.equals("SHORT") && isShortExitCondition(todayLevel, currentPrice)) {
                    closeShort(position, currentPrice, candleTime);
                    return;
                }
            }

        } catch (Exception e) {
            log.debug("Error processing minute: {}", e.getMessage());
        }
    }

    private boolean isLongSignal(KeltnerLevel yesterdayLevel, LocalDateTime candleTime, BigDecimal currentPrice) {
        boolean yesterdaySignal = yesterdayLevel.close != null &&
                yesterdayLevel.close.compareTo(yesterdayLevel.lowerBand) < 0;

        if (!yesterdaySignal) return false;

        if (ENTRY_ONLY_IF_OUTSIDE_BANDS) {
            boolean isFirstMinuteOfDay = candleTime.getHour() == 10 && candleTime.getMinute() == 0;
            if (!isFirstMinuteOfDay) return false;
            return currentPrice.compareTo(yesterdayLevel.lowerBand) < 0;
        } else {
            return true;
        }
    }

    private boolean isShortSignal(KeltnerLevel yesterdayLevel, LocalDateTime candleTime, BigDecimal currentPrice) {
        boolean yesterdaySignal = yesterdayLevel.close != null &&
                yesterdayLevel.close.compareTo(yesterdayLevel.upperBand) > 0;

        if (!yesterdaySignal) return false;

        if (ENTRY_ONLY_IF_OUTSIDE_BANDS) {
            boolean isFirstMinuteOfDay = candleTime.getHour() == 10 && candleTime.getMinute() == 0;
            if (!isFirstMinuteOfDay) return false;
            return currentPrice.compareTo(yesterdayLevel.upperBand) > 0;
        } else {
            return true;
        }
    }

    private boolean isLongExitCondition(KeltnerLevel todayLevel, BigDecimal currentPrice) {
        if (todayLevel == null) return false;
        if (EXIT_AT_MIDDLE_BAND) {
            return currentPrice.compareTo(todayLevel.middleBand) >= 0;
        } else {
            return currentPrice.compareTo(todayLevel.upperBand) >= 0;
        }
    }

    private boolean isShortExitCondition(KeltnerLevel todayLevel, BigDecimal currentPrice) {
        if (todayLevel == null) return false;
        if (EXIT_AT_MIDDLE_BAND) {
            return currentPrice.compareTo(todayLevel.middleBand) <= 0;
        } else {
            return currentPrice.compareTo(todayLevel.lowerBand) <= 0;
        }
    }

    private BigDecimal getPositionSize() {
        return currentCapital.multiply(POSITION_SIZE_PERCENT).setScale(2, RoundingMode.HALF_UP);
    }

    private boolean checkStopLoss(Position position, BigDecimal currentPrice, LocalDateTime time, KeltnerLevel todayLevel) {
        if (todayLevel == null || todayLevel.atr == null || todayLevel.atr.compareTo(BigDecimal.ZERO) == 0) {
            return false;
        }

        BigDecimal stopDistance = todayLevel.atr.multiply(BigDecimal.valueOf(STOP_LOSS_ATR_MULTIPLIER));
        BigDecimal stopPrice;

        if (position.type.equals("LONG")) {
            stopPrice = position.entryPrice.subtract(stopDistance);
            if (currentPrice.compareTo(stopPrice) <= 0) {
                BigDecimal lossAmount = position.size.multiply(
                        position.entryPrice.subtract(currentPrice).divide(position.entryPrice, 4, RoundingMode.HALF_UP)
                );
                currentCapital = currentCapital.add(position.size).add(lossAmount);

                recordTrade(position.symbol, "LONG", position.entryPrice, currentPrice, lossAmount,
                        time.toLocalDate().toString(), position.size, position.openTime, time, todayLevel.atr, "STOP_LOSS");

                openPositions.remove(position.symbol);
                updateCapitalStats();
                stopLossExecuted.incrementAndGet();
                return true;
            }
        } else if (position.type.equals("SHORT")) {
            stopPrice = position.entryPrice.add(stopDistance);
            if (currentPrice.compareTo(stopPrice) >= 0) {
                BigDecimal lossAmount = position.size.multiply(
                        currentPrice.subtract(position.entryPrice).divide(position.entryPrice, 4, RoundingMode.HALF_UP)
                );
                currentCapital = currentCapital.add(position.size).add(lossAmount);

                recordTrade(position.symbol, "SHORT", position.entryPrice, currentPrice, lossAmount,
                        time.toLocalDate().toString(), position.size, position.openTime, time, todayLevel.atr, "STOP_LOSS");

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
        String exitReason = "TIMEOUT_" + MAX_HOLDING_DAYS + "DAYS";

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
                time.toLocalDate().toString(), position.size, position.openTime, time, null, exitReason);

        openPositions.remove(position.symbol);
        updateCapitalStats();
    }

    private void executeLong(String symbol, BigDecimal price, LocalDateTime time, BigDecimal size, String signalType) {
        openPositions.put(symbol, new Position(symbol, "LONG", price, size, time));
        currentCapital = currentCapital.subtract(size);
        updateCapitalStats();

        if ("CLASSIC".equals(signalType)) {
            classicSignalsExecuted.incrementAndGet();
        } else {
            gapSignalsExecuted.incrementAndGet();
        }

        log.info("🔵 ВХОД LONG {} [{}]: ЦЕНА={}, РАЗМЕР={}, КАПИТАЛ={}",
                symbol, signalType, price, size, currentCapital.setScale(2, RoundingMode.HALF_UP));
    }

    private void executeShort(String symbol, BigDecimal price, LocalDateTime time, BigDecimal size, String signalType) {
        openPositions.put(symbol, new Position(symbol, "SHORT", price, size, time));
        currentCapital = currentCapital.subtract(size);
        updateCapitalStats();

        if ("CLASSIC".equals(signalType)) {
            classicSignalsExecuted.incrementAndGet();
        } else {
            gapSignalsExecuted.incrementAndGet();
        }

        log.info("🔴 ВХОД SHORT {} [{}]: ЦЕНА={}, РАЗМЕР={}, КАПИТАЛ={}",
                symbol, signalType, price, size, currentCapital.setScale(2, RoundingMode.HALF_UP));
    }

    private void closeLong(Position position, BigDecimal price, LocalDateTime time) {
        BigDecimal profitPercent = price.subtract(position.entryPrice).divide(position.entryPrice, 4, RoundingMode.HALF_UP);
        BigDecimal profitAmount = position.size.multiply(profitPercent);
        currentCapital = currentCapital.add(position.size).add(profitAmount);

        recordTrade(position.symbol, "LONG", position.entryPrice, price, profitAmount,
                time.toLocalDate().toString(), position.size, position.openTime, time, null, "EXIT_MIDDLE");

        openPositions.remove(position.symbol);
        updateCapitalStats();
    }

    private void closeShort(Position position, BigDecimal price, LocalDateTime time) {
        BigDecimal profitPercent = position.entryPrice.subtract(price).divide(position.entryPrice, 4, RoundingMode.HALF_UP);
        BigDecimal profitAmount = position.size.multiply(profitPercent);
        currentCapital = currentCapital.add(position.size).add(profitAmount);

        recordTrade(position.symbol, "SHORT", position.entryPrice, price, profitAmount,
                time.toLocalDate().toString(), position.size, position.openTime, time, null, "EXIT_MIDDLE");

        openPositions.remove(position.symbol);
        updateCapitalStats();
    }

    private void recordTrade(String symbol, String type, BigDecimal entryPrice, BigDecimal exitPrice,
                             BigDecimal profit, String date, BigDecimal size,
                             LocalDateTime buyTime, LocalDateTime sellTime, BigDecimal atr, String reason) {
        long daysHeld = 0;
        if (buyTime != null && sellTime != null) {
            daysHeld = Duration.between(buyTime, sellTime).toDays();
        }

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
        trade.daysHeld = daysHeld;
        trade.atr = atr != null ? atr : BigDecimal.ZERO;
        trade.reason = reason;
        trades.add(trade);

        try (PrintWriter writer = new PrintWriter(new FileWriter(TRADES_LOG_FILE, true))) {
            String buyTimeStr = buyTime != null ? formatTime(buyTime) : "N/A";
            String sellTimeStr = sellTime != null ? formatTime(sellTime) : "OPEN";
            String atrStr = trade.atr.compareTo(BigDecimal.ZERO) != 0 ? trade.atr.setScale(2, RoundingMode.HALF_UP).toString() : "N/A";

            writer.printf("%-4d | %-12s | %-6s | %-8s | %-19s | %-19s | %-10.2f | %-10.2f | %+12.2f | %-10s | %s%n",
                    trade.id, trade.symbol, trade.type, trade.reason, buyTimeStr, sellTimeStr,
                    trade.entryPrice, trade.exitPrice, trade.profit, atrStr, trade.date);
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

    private void closeAllPositions() {
        log.info("🔒 Закрытие всех открытых позиций...");
        LocalDateTime now = LocalDateTime.now();
        for (Map.Entry<String, Position> entry : openPositions.entrySet()) {
            Position position = entry.getValue();
            BigDecimal lossAmount = position.size.multiply(new BigDecimal("-1"));
            currentCapital = currentCapital.add(position.size).add(lossAmount);

            recordTrade(position.symbol, position.type, position.entryPrice, position.entryPrice,
                    lossAmount, now.toLocalDate().toString(), position.size, position.openTime, now, null, "FORCED_CLOSE");
        }
        openPositions.clear();
        updateCapitalStats();
    }

    @PreDestroy
    public void shutdown() {
        log.info("🛑 Завершение работы MEKetlera...");

        if (!openPositions.isEmpty()) {
            closeAllPositions();
        }

        endTime = LocalDateTime.now();
        saveReport();
        printReport();

        log.info("📁 Журнал сделок: {}", Paths.get(TRADES_LOG_FILE).toAbsolutePath());
    }

    private void saveReport() {
        try {
            new File("logs").mkdirs();
            try (PrintWriter writer = new PrintWriter(new FileWriter(REPORT_FILE, false))) {
                String separator = "=".repeat(80);

                writer.println(separator);
                writer.println("📈 СТРАТЕГИЯ КАНАЛОВ КЕЛЬТНЕРА - ОТЧЁТ (С ГЭП-СИГНАЛАМИ)");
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
                writer.println("   Классических сигналов: " + String.format("%,d", classicSignalsExecuted.get()));
                writer.println("   ГЭП-СИГНАЛОВ:          " + String.format("%,d", gapSignalsExecuted.get()));
                writer.println("   Стоп-лосс сработал:    " + stopLossExecuted.get());
                writer.println("   Пропущено (нет уровней): " + minutesSkippedNoLevels.get());
                writer.println("   Всего сделок:          " + trades.size());

                long profitable = trades.stream().filter(t -> t.profit.compareTo(BigDecimal.ZERO) > 0).count();
                long losing = trades.stream().filter(t -> t.profit.compareTo(BigDecimal.ZERO) < 0).count();
                writer.println("   Прибыльных сделок:     " + profitable);
                writer.println("   Убыточных сделок:      " + losing);
                writer.println("   Win rate:              " + (trades.isEmpty() ? 0 : profitable * 100 / trades.size()) + "%");
                writer.println();
                writer.println("⚙️ ПАРАМЕТРЫ СТРАТЕГИИ:");
                writer.println("   ENTRY_ONLY_IF_OUTSIDE_BANDS: " + ENTRY_ONLY_IF_OUTSIDE_BANDS);
                writer.println("   ENABLE_GAP_SIGNALS:           " + ENABLE_GAP_SIGNALS);
                writer.println("   GAP_STRONG_THRESHOLD:         " + GAP_STRONG_THRESHOLD + " × ATR");
                writer.println("   GAP_WEAK_THRESHOLD:           " + GAP_WEAK_THRESHOLD + " × ATR");
                writer.println("   EXIT_AT_MIDDLE_BAND:          " + EXIT_AT_MIDDLE_BAND);
                writer.println("   POSITION_SIZE:                " + POSITION_SIZE_PERCENT.multiply(new BigDecimal("100")) + "%");
                writer.println("   STOP_LOSS_ATR_MULTIPLIER:      " + STOP_LOSS_ATR_MULTIPLIER);

                if (isBankrupt) {
                    writer.println();
                    writer.println("💀 БАНКРОТСТВО на дате: " + bankruptcyDate);
                }

                writer.println(separator);
            }
        } catch (Exception e) {
            log.error("Failed to save report: {}", e.getMessage());
        }
    }

    private void printReport() {
        String separator = "=".repeat(80);
        log.info(separator);
        log.info("📈 СТРАТЕГИЯ КАНАЛОВ КЕЛЬТНЕРА - ИТОГИ");
        log.info(separator);
        log.info("   Финальный капитал: {}", currentCapital.setScale(2, RoundingMode.HALF_UP));
        BigDecimal totalReturn = currentCapital.subtract(INITIAL_CAPITAL);
        BigDecimal percentReturn = totalReturn.multiply(new BigDecimal("100")).divide(INITIAL_CAPITAL, 2, RoundingMode.HALF_UP);
        log.info("   Общая прибыль: {} ({}%)", totalReturn.setScale(2, RoundingMode.HALF_UP), percentReturn);
        log.info("   Всего сделок: {}", trades.size());
        log.info("   Из них гэп-сигналов: {}", gapSignalsExecuted.get());
        long profitable = trades.stream().filter(t -> t.profit.compareTo(BigDecimal.ZERO) > 0).count();
        log.info("   Win rate: {}%", (trades.isEmpty() ? 0 : profitable * 100 / trades.size()));
        if (isBankrupt) log.info("   💀 БАНКРОТСТВО на дате: {}", bankruptcyDate);
        log.info(separator);
    }

    // ==================== ВНУТРЕННИЕ КЛАССЫ ====================

    private static class KeltnerLevel {
        String date;
        BigDecimal upperBand;
        BigDecimal middleBand;
        BigDecimal lowerBand;
        BigDecimal close;
        BigDecimal atr;
    }

    private static class Position {
        final String symbol;
        final String type;
        final BigDecimal entryPrice;
        final BigDecimal size;
        final LocalDateTime openTime;

        Position(String symbol, String type, BigDecimal entryPrice, BigDecimal size, LocalDateTime openTime) {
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
        BigDecimal entryPrice;
        BigDecimal exitPrice;
        BigDecimal profit;
        String date;
        BigDecimal size;
        LocalDateTime buyTime;
        LocalDateTime sellTime;
        long daysHeld;
        BigDecimal atr;
        String reason;
    }
}