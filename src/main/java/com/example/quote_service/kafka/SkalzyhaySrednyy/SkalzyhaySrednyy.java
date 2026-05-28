// Файл: SkalzyhaySrednyy.java
// Путь: com.example.quote_service.kafka.SkalzyhaySrednyy.SkalzyhaySrednyy

package com.example.quote_service.kafka.SkalzyhaySrednyy;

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
 * SkalzyhaySrednyy - Исполнитель сигналов для стратегии скользящих средних
 *
 * ВЕРСИЯ 2.0: КЛАССИЧЕСКАЯ ЛОГИКА (сигнал по вчерашнему дню, вход в 10:00)
 *
 * ЧТО ДЕЛАЕТ:
 * - Читает минуты из топика "quotes_sorted" (уже отсортированы!)
 * - Читает уровни MA из топика "LCSkalzyhaySrednyy"
 * - Сигнал: вчера MA_fast пересекла MA_slow (Golden Cross или Death Cross)
 * - Вход: на следующий день в 10:00
 * - Выход: при обратном пересечении
 * - При завершении конвертирует все позиции в капитал по последней цене
 */
//@Component
public class SkalzyhaySrednyy {

    private static final Logger log = LoggerFactory.getLogger(SkalzyhaySrednyy.class);

    // ================================================
    // НАСТРОЙКИ СТРАТЕГИИ
    // ================================================

    private static final int FAST_PERIOD = 10;
    private static final int SLOW_PERIOD = 40;
    private static final double CROSS_THRESHOLD_PERCENT = 1.0;
    private static final int CONFIRMATION_DAYS = 1;

    // Классический параметр: вход только в 10:00
    private static final boolean ENTRY_AT_FIRST_MINUTE = true;

    private static final BigDecimal INITIAL_CAPITAL = new BigDecimal("1000000");
    private static final BigDecimal POSITION_SIZE_PERCENT = new BigDecimal("0.02");
    private static final BigDecimal STOP_LOSS_PERCENT = new BigDecimal("0.1");
    private static final int MAX_HOLDING_DAYS = 0;

    // ================================================
    // KAFKA КОНФИГУРАЦИЯ
    // ================================================

    private static final String QUOTES_SORTED_TOPIC = "quotes_sorted";
    private static final String LEVELS_TOPIC = "LCSkalzyhaySrednyy";

    private static final String REPORT_FILE = "logs/skalzyhay_srednyy_report.txt";
    private static final String TRADES_LOG_FILE = "logs/skalzyhay_srednyy_trades.txt";

    @Value("${spring.kafka.bootstrap-servers:localhost:9092}")
    private String bootstrapServers;

    private final ObjectMapper objectMapper = new ObjectMapper()
            .registerModule(new JavaTimeModule())
            .disable(SerializationFeature.WRITE_DATES_AS_TIMESTAMPS);

    // Хранилище уровней MA: Map<symbol, Map<date, Level>>
    private final Map<String, Map<String, Level>> levelsStore = new ConcurrentHashMap<>();

    // Хранилище последних цен для каждого символа (для корректного закрытия при завершении)
    private final Map<String, BigDecimal> lastPrices = new ConcurrentHashMap<>();

    // Торговая статистика
    private BigDecimal currentCapital = INITIAL_CAPITAL;
    private BigDecimal maxCapital = INITIAL_CAPITAL;
    private BigDecimal minCapital = INITIAL_CAPITAL;

    private final List<Trade> trades = new ArrayList<>();
    private final Map<String, Position> openPositions = new ConcurrentHashMap<>();

    private final AtomicLong minutesProcessed = new AtomicLong(0);
    private final AtomicLong signalsExecuted = new AtomicLong(0);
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
        log.info("📈 ========== SKALZYHAY SREDNYY v2.0 (КЛАССИЧЕСКАЯ ЛОГИКА) ==========");
        log.info("📅 Started at: {}", startTime.format(DateTimeFormatter.ofPattern("yyyy-MM-dd HH:mm:ss.SSS")));
        log.info("📋 Quotes topic (sorted): {}", QUOTES_SORTED_TOPIC);
        log.info("📋 Levels topic: {}", LEVELS_TOPIC);
        log.info("⚙️ Параметры: FAST={}, SLOW={}, THRESHOLD={}%, CONFIRMATION_DAYS={}",
                FAST_PERIOD, SLOW_PERIOD, CROSS_THRESHOLD_PERCENT, CONFIRMATION_DAYS);
        log.info("⏰ Вход: ТОЛЬКО в 10:00 (первая минута дня)");
        log.info("📊 Сигнал: по вчерашним уровням MA");
        log.info("💰 Начальный капитал: {}", INITIAL_CAPITAL);
        log.info("💼 Размер позиции: {}%", POSITION_SIZE_PERCENT.multiply(new BigDecimal("100")));
        log.info("🛑 Стоп-лосс: {}%", STOP_LOSS_PERCENT.multiply(new BigDecimal("100")));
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
                writer.println("📊 ЖУРНАЛ СДЕЛОК - СТРАТЕГИЯ СКОЛЬЗЯЩИХ СРЕДНИХ v2.0");
                writer.println("📅 Создан: " + LocalDateTime.now().format(DateTimeFormatter.ofPattern("yyyy-MM-dd HH:mm:ss")));
                writer.println("⚙️ Параметры: FAST=" + FAST_PERIOD + ", SLOW=" + SLOW_PERIOD +
                        ", THRESHOLD=" + CROSS_THRESHOLD_PERCENT + "%, CONFIRMATION=" + CONFIRMATION_DAYS);
                writer.println(separator);
                writer.println();
                writer.printf("%-4s | %-12s | %-6s | %-12s | %-19s | %-19s | %-10s | %-10s | %-12s | %-10s | %s%n",
                        "№", "СИМВОЛ", "ТИП", "СИГНАЛ", "ВРЕМЯ ВХОДА", "ВРЕМЯ ВЫХОДА",
                        "ЦЕНА ВХ", "ЦЕНА ВЫХ", "ПРИБЫЛЬ", "MA10", "ДАТА");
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
            log.info("📥 Шаг 1/2: Загрузка уровней MA из топика {}...", LEVELS_TOPIC);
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
        if (time == null) return "N/A";
        return time.format(DateTimeFormatter.ofPattern("yyyy-MM-dd HH:mm:ss"));
    }

    private void loadLevels() {
        Properties props = new Properties();
        props.put(ConsumerConfig.BOOTSTRAP_SERVERS_CONFIG, bootstrapServers);
        props.put(ConsumerConfig.GROUP_ID_CONFIG, "ma-loader-" + System.currentTimeMillis());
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
                    if (emptyPolls == 1) {
                        log.info("   ⏳ Ожидание данных из топика {}...", LEVELS_TOPIC);
                    }
                } else {
                    emptyPolls = 0;
                    hasData = true;
                    for (ConsumerRecord<String, String> record : records) {
                        try {
                            JsonNode node = objectMapper.readTree(record.value());
                            String symbol = node.has("symbol") ? node.get("symbol").asText() : null;
                            String date = node.has("date") ? node.get("date").asText() : null;
                            if (symbol == null || date == null) continue;

                            Level level = new Level();
                            level.date = date;
                            level.maFast = node.has("ma_fast") ? new BigDecimal(node.get("ma_fast").asText()) : null;
                            level.maSlow = node.has("ma_slow") ? new BigDecimal(node.get("ma_slow").asText()) : null;
                            level.close = node.has("close") ? new BigDecimal(node.get("close").asText()) : null;

                            if (level.maFast == null || level.maSlow == null) continue;

                            levelsStore.computeIfAbsent(symbol, k -> new HashMap<>()).put(date, level);
                            levelsLoaded++;
                        } catch (Exception e) {
                            log.debug("Error parsing level: {}", e.getMessage());
                        }
                    }

                    if (levelsLoaded % 10000 == 0) {
                        log.info("   📥 Загружено {} уровней", String.format("%,d", levelsLoaded));
                    }
                }
            }

            if (!hasData) {
                log.warn("   ⚠️ Не удалось загрузить уровни из топика {}", LEVELS_TOPIC);
                log.warn("   ⚠️ Убедитесь, что LSSkalzyhaySrednyy запущен и обработал дневные свечи");
            } else {
                log.info("   ✅ Загружено {} уровней", String.format("%,d", levelsLoaded));
            }
        }
    }

    private void processMinutesFromSortedTopic() {
        Properties props = new Properties();
        props.put(ConsumerConfig.BOOTSTRAP_SERVERS_CONFIG, bootstrapServers);
        props.put(ConsumerConfig.GROUP_ID_CONFIG, "skalzyhay-v2-" + System.currentTimeMillis());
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
                        log.info("   📊 Обработано: {} минут ({} мин/сек), капитал: {}, сделок: {}, открыто: {}",
                                String.format("%,d", processed),
                                String.format("%,d", minutesPerSecond),
                                currentCapital.setScale(2, RoundingMode.HALF_UP),
                                trades.size(),
                                openPositions.size());
                        lastLogTime = now;
                    }
                }
            }

            long totalTime = System.currentTimeMillis() - startProcessTime;
            log.info("✅ Обработка завершена. Всего минут: {}, время: {} сек",
                    String.format("%,d", minutesProcessed.get()), totalTime / 1000);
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

            Map<String, Level> symbolLevels = levelsStore.get(symbol);
            if (symbolLevels == null || symbolLevels.isEmpty()) {
                minutesSkippedNoLevels.incrementAndGet();
                return;
            }

            // ================================================
            // 1. Получаем уровни за ВЧЕРА (сигнальный день)
            // ================================================
            Level yesterdayLevel = null;
            LocalDate yesterdayDate = candleTime.toLocalDate().minusDays(1);
            for (int offset = 1; offset <= 5; offset++) {
                LocalDate checkDate = candleTime.toLocalDate().minusDays(offset);
                Level level = symbolLevels.get(checkDate.toString());
                if (level != null) {
                    yesterdayLevel = level;
                    break;
                }
            }

            // Получаем уровень за сегодня (для выхода)
            Level todayLevel = symbolLevels.get(currentDateStr);

            // ================================================
            // 2. Получаем уровень за позавчера (для пересечения)
            // ================================================
            Level dayBeforeLevel = null;
            LocalDate dayBeforeDate = candleTime.toLocalDate().minusDays(2);
            if (symbolLevels.containsKey(dayBeforeDate.toString())) {
                dayBeforeLevel = symbolLevels.get(dayBeforeDate.toString());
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

                // Выход по обратному сигналу
                if (position.type.equals("LONG") && isExitLong(yesterdayLevel)) {
                    closeLong(position, currentPrice, candleTime);
                    return;
                }
                if (position.type.equals("SHORT") && isExitShort(yesterdayLevel)) {
                    closeShort(position, currentPrice, candleTime);
                    return;
                }
            }

            // ================================================
            // 3. НЕТ ПОЗИЦИИ - проверяем сигналы по ВЧЕРАШНИМ уровням
            //    Вход ТОЛЬКО в 10:00
            // ================================================
            if (position == null) {
                boolean isEntryTime = !ENTRY_AT_FIRST_MINUTE ||
                        (candleTime.getHour() == 10 && candleTime.getMinute() == 0);

                if (isEntryTime && yesterdayLevel != null && dayBeforeLevel != null) {
                    BigDecimal positionSize = getPositionSize();
                    if (currentCapital.compareTo(positionSize) >= 0) {

                        // Проверяем Golden Cross (бычий сигнал)
                        if (isGoldenCross(yesterdayLevel, dayBeforeLevel, currentPrice)) {
                            executeLong(symbol, currentPrice, candleTime, positionSize, "GOLDEN_CROSS");
                            return;
                        }

                        // Проверяем Death Cross (медвежий сигнал)
                        if (isDeathCross(yesterdayLevel, dayBeforeLevel, currentPrice)) {
                            executeShort(symbol, currentPrice, candleTime, positionSize, "DEATH_CROSS");
                            return;
                        }
                    }
                }
            }

        } catch (Exception e) {
            log.debug("Error processing minute: {}", e.getMessage());
        }
    }

    /**
     * Проверка Golden Cross (бычье пересечение)
     * Сигнал: вчера MA_fast пересекла MA_slow снизу вверх
     */
    private boolean isGoldenCross(Level yesterdayLevel, Level dayBeforeLevel, BigDecimal currentPrice) {
        if (yesterdayLevel == null || dayBeforeLevel == null) return false;

        boolean wasBelow = dayBeforeLevel.maFast.compareTo(dayBeforeLevel.maSlow) <= 0;
        boolean isAbove = yesterdayLevel.maFast.compareTo(yesterdayLevel.maSlow) > 0;

        if (!wasBelow || !isAbove) return false;

        // Дополнительная фильтрация: расстояние между MA должно быть > порога
        if (CONFIRMATION_DAYS == 1) {
            BigDecimal distance = yesterdayLevel.maFast.subtract(yesterdayLevel.maSlow).abs();
            BigDecimal threshold = currentPrice.multiply(BigDecimal.valueOf(CROSS_THRESHOLD_PERCENT / 100));
            return distance.compareTo(threshold) > 0;
        }

        return true;
    }

    /**
     * Проверка Death Cross (медвежье пересечение)
     * Сигнал: вчера MA_fast пересекла MA_slow сверху вниз
     */
    private boolean isDeathCross(Level yesterdayLevel, Level dayBeforeLevel, BigDecimal currentPrice) {
        if (yesterdayLevel == null || dayBeforeLevel == null) return false;

        boolean wasAbove = dayBeforeLevel.maFast.compareTo(dayBeforeLevel.maSlow) >= 0;
        boolean isBelow = yesterdayLevel.maFast.compareTo(yesterdayLevel.maSlow) < 0;

        if (!wasAbove || !isBelow) return false;

        if (CONFIRMATION_DAYS == 1) {
            BigDecimal distance = yesterdayLevel.maFast.subtract(yesterdayLevel.maSlow).abs();
            BigDecimal threshold = currentPrice.multiply(BigDecimal.valueOf(CROSS_THRESHOLD_PERCENT / 100));
            return distance.compareTo(threshold) > 0;
        }

        return true;
    }

    private boolean isExitLong(Level yesterdayLevel) {
        if (yesterdayLevel == null) return false;
        return yesterdayLevel.maFast.compareTo(yesterdayLevel.maSlow) < 0;
    }

    private boolean isExitShort(Level yesterdayLevel) {
        if (yesterdayLevel == null) return false;
        return yesterdayLevel.maFast.compareTo(yesterdayLevel.maSlow) > 0;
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
                        time.toLocalDate().toString(), position.size, position.openTime, time);
                log.warn("🛑 СТОП-ЛОСС LONG {}: ВХОД={}, ВЫХОД={}, УБЫТОК={}, КАПИТАЛ={}",
                        position.symbol, position.entryPrice, currentPrice,
                        lossAmount.setScale(2, RoundingMode.HALF_UP),
                        currentCapital.setScale(2, RoundingMode.HALF_UP));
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
                        time.toLocalDate().toString(), position.size, position.openTime, time);
                log.warn("🛑 СТОП-ЛОСС SHORT {}: ВХОД={}, ВЫХОД={}, УБЫТОК={}, КАПИТАЛ={}",
                        position.symbol, position.entryPrice, currentPrice,
                        lossAmount.setScale(2, RoundingMode.HALF_UP),
                        currentCapital.setScale(2, RoundingMode.HALF_UP));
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
                time.toLocalDate().toString(), position.size, position.openTime, time);
        openPositions.remove(position.symbol);
        updateCapitalStats();
    }

    private void executeLong(String symbol, BigDecimal price, LocalDateTime time, BigDecimal size, String signal) {
        openPositions.put(symbol, new Position(symbol, "LONG", price, size, time));
        currentCapital = currentCapital.subtract(size);
        updateCapitalStats();
        signalsExecuted.incrementAndGet();

        log.info("🔵 ПОКУПКА LONG {} [{}]: ЦЕНА={}, РАЗМЕР={}, КАПИТАЛ={}, ВРЕМЯ={}",
                symbol, signal, price, size,
                currentCapital.setScale(2, RoundingMode.HALF_UP), formatTime(time));
    }

    private void executeShort(String symbol, BigDecimal price, LocalDateTime time, BigDecimal size, String signal) {
        openPositions.put(symbol, new Position(symbol, "SHORT", price, size, time));
        currentCapital = currentCapital.subtract(size);
        updateCapitalStats();
        signalsExecuted.incrementAndGet();

        log.info("🔴 ПОКУПКА SHORT {} [{}]: ЦЕНА={}, РАЗМЕР={}, КАПИТАЛ={}, ВРЕМЯ={}",
                symbol, signal, price, size,
                currentCapital.setScale(2, RoundingMode.HALF_UP), formatTime(time));
    }

    private void closeLong(Position position, BigDecimal price, LocalDateTime time) {
        BigDecimal profitPercent = price.subtract(position.entryPrice).divide(position.entryPrice, 4, RoundingMode.HALF_UP);
        BigDecimal profitAmount = position.size.multiply(profitPercent);
        currentCapital = currentCapital.add(position.size).add(profitAmount);

        recordTrade(position.symbol, "LONG", position.entryPrice, price, profitAmount,
                time.toLocalDate().toString(), position.size, position.openTime, time);

        log.info("🟢 ПРОДАЖА LONG {}: ВХОД={} в {}, ВЫХОД={} в {}, ПРИБЫЛЬ={}, КАПИТАЛ={}",
                position.symbol, position.entryPrice, formatTime(position.openTime),
                price, formatTime(time),
                profitAmount.setScale(2, RoundingMode.HALF_UP),
                currentCapital.setScale(2, RoundingMode.HALF_UP));

        openPositions.remove(position.symbol);
        updateCapitalStats();
    }

    private void closeShort(Position position, BigDecimal price, LocalDateTime time) {
        BigDecimal profitPercent = position.entryPrice.subtract(price).divide(position.entryPrice, 4, RoundingMode.HALF_UP);
        BigDecimal profitAmount = position.size.multiply(profitPercent);
        currentCapital = currentCapital.add(position.size).add(profitAmount);

        recordTrade(position.symbol, "SHORT", position.entryPrice, price, profitAmount,
                time.toLocalDate().toString(), position.size, position.openTime, time);

        log.info("🟣 ПРОДАЖА SHORT {}: ВХОД={} в {}, ВЫХОД={} в {}, ПРИБЫЛЬ={}, КАПИТАЛ={}",
                position.symbol, position.entryPrice, formatTime(position.openTime),
                price, formatTime(time),
                profitAmount.setScale(2, RoundingMode.HALF_UP),
                currentCapital.setScale(2, RoundingMode.HALF_UP));

        openPositions.remove(position.symbol);
        updateCapitalStats();
    }

    private void recordTrade(String symbol, String type, BigDecimal entryPrice, BigDecimal exitPrice,
                             BigDecimal profit, String date, BigDecimal size,
                             LocalDateTime buyTime, LocalDateTime sellTime) {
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
        trades.add(trade);

        try (PrintWriter writer = new PrintWriter(new FileWriter(TRADES_LOG_FILE, true))) {
            String buyTimeStr = buyTime != null ? formatTime(buyTime) : "N/A";
            String sellTimeStr = sellTime != null ? formatTime(sellTime) : "OPEN";

            writer.printf("%-4d | %-12s | %-6s | %-12s | %-19s | %-19s | %-10.2f | %-10.2f | %+12.2f | %s%n",
                    trade.id, trade.symbol, trade.type, "MA_CROSS", buyTimeStr, sellTimeStr,
                    trade.entryPrice, trade.exitPrice, trade.profit, trade.date);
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

    private BigDecimal getLastPriceForSymbol(String symbol) {
        return lastPrices.get(symbol);
    }

    /**
     * Конвертирует все открытые позиции в капитал по последней известной цене
     * Деньги возвращаются на счёт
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

            BigDecimal finalPrice = getLastPriceForSymbol(position.symbol);
            if (finalPrice == null) {
                finalPrice = position.entryPrice;
                log.warn("   ⚠️ Не найдена последняя цена для {}, использую цену входа {}", position.symbol, finalPrice);
            }

            BigDecimal profit;
            if (position.type.equals("LONG")) {
                profit = position.size.multiply(
                        finalPrice.subtract(position.entryPrice).divide(position.entryPrice, 4, RoundingMode.HALF_UP)
                );
            } else {
                profit = position.size.multiply(
                        position.entryPrice.subtract(finalPrice).divide(position.entryPrice, 4, RoundingMode.HALF_UP)
                );
            }

            currentCapital = currentCapital.add(position.size).add(profit);

            recordTrade(position.symbol, position.type, position.entryPrice, finalPrice, profit,
                    now.toLocalDate().toString(), position.size, position.openTime, now);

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
        log.info("🛑 Завершение работы SkalzyhaySrednyy v2.0...");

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
                writer.println("📈 СТРАТЕГИЯ СКОЛЬЗЯЩИХ СРЕДНИХ v2.0 - ОТЧЁТ");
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
                writer.println("   Выполнено сигналов:    " + String.format("%,d", signalsExecuted.get()));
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
                writer.println("   FAST_PERIOD:           " + FAST_PERIOD);
                writer.println("   SLOW_PERIOD:           " + SLOW_PERIOD);
                writer.println("   ENTRY_AT_FIRST_MINUTE: " + ENTRY_AT_FIRST_MINUTE);
                writer.println("   POSITION_SIZE:         " + POSITION_SIZE_PERCENT.multiply(new BigDecimal("100")) + "%");
                writer.println("   STOP_LOSS:             " + STOP_LOSS_PERCENT.multiply(new BigDecimal("100")) + "%");
                writer.println();
                writer.println("📁 Журнал сделок: " + TRADES_LOG_FILE);

                if (isBankrupt) {
                    writer.println();
                    writer.println("💀 БАНКРОТСТВО на дате: " + bankruptcyDate);
                }

                if (lastProcessedMinute != null) {
                    writer.println();
                    writer.println("🕐 Последняя обработанная минута: " + formatTime(lastProcessedMinute));
                }

                if (startTime != null && endTime != null) {
                    Duration duration = Duration.between(startTime, endTime);
                    writer.println("⏱️ ВРЕМЯ ВЫПОЛНЕНИЯ:");
                    writer.println("   Начало:   " + startTime.format(DateTimeFormatter.ofPattern("yyyy-MM-dd HH:mm:ss")));
                    writer.println("   Конец:    " + endTime.format(DateTimeFormatter.ofPattern("yyyy-MM-dd HH:mm:ss")));
                    writer.println("   Длительность: " + duration.toMillis() + " ms (" + duration.getSeconds() + " сек)");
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
        log.info("📈 СТРАТЕГИЯ СКОЛЬЗЯЩИХ СРЕДНИХ v2.0 - ИТОГИ");
        log.info(separator);
        log.info("   Финальный капитал: {}", currentCapital.setScale(2, RoundingMode.HALF_UP));
        BigDecimal totalReturn = currentCapital.subtract(INITIAL_CAPITAL);
        BigDecimal percentReturn = totalReturn.multiply(new BigDecimal("100")).divide(INITIAL_CAPITAL, 2, RoundingMode.HALF_UP);
        log.info("   Общая прибыль: {} ({}%)", totalReturn.setScale(2, RoundingMode.HALF_UP), percentReturn);
        log.info("   Всего сделок: {}", trades.size());
        long profitable = trades.stream().filter(t -> t.profit.compareTo(BigDecimal.ZERO) > 0).count();
        log.info("   Win rate: {}%", (trades.isEmpty() ? 0 : profitable * 100 / trades.size()));
        if (isBankrupt) log.info("   💀 БАНКРОТСТВО на дате: {}", bankruptcyDate);
        log.info("   📁 Журнал сделок: {}", Paths.get(TRADES_LOG_FILE).toAbsolutePath());
        log.info(separator);
        log.info("💰 ДЕНЬГИ ВОЗВРАЩЕНЫ НА СЧЁТ: {}", currentCapital.setScale(2, RoundingMode.HALF_UP));
    }

    // ==================== ВНУТРЕННИЕ КЛАССЫ ====================

    private static class Level {
        String date;
        BigDecimal maFast;
        BigDecimal maSlow;
        BigDecimal close;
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
    }
}