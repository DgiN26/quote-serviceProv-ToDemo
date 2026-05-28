// Файл: MEStochastic.java
// Путь: com.example.quote_service.kafka.Stochastic.MEStochastic

package com.example.quote_service.kafka.Stochastic;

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
 * MEStochastic - Минутный исполнитель для стратегии Стохастика
 *
 * ВЕРСИЯ 3.0: С МИНУТНОЙ БУФЕРИЗАЦИЕЙ ДЛЯ СИНХРОННОСТИ
 *
 * ЧТО ДЕЛАЕТ:
 * - Читает отсортированные минуты из "quotes_stocks_sorted"
 * - Загружает уровни Стохастика из "LCStochastic"
 * - БУФЕРИЗУЕТ все свечи за одну минуту перед обработкой
 * - Принимает торговые решения на основе сигналов (все символы минуты обрабатываются вместе)
 *
 * ПРИОРИТЕТ СИГНАЛОВ (от сильного к слабому):
 * 1. Дивергенция → вход без фильтрации
 * 2. Пересечение %K и %D в зонах oversold/overbought → вход
 * 3. Выход из зон oversold/overbought → подтверждение разворота
 *
 * ВЫХОД:
 * - При смене сигнала на противоположный
 * - При FORCED_CLOSE в shutdown (все позиции конвертируются в капитал)
 */
//@Component
public class MEStochasticv3 {

    private static final Logger log = LoggerFactory.getLogger(MEStochastic.class);

    // ================================================
    // НАСТРОЙКИ СТРАТЕГИИ СТОХАСТИКА
    // ================================================

    // Сигналы
    private static final boolean ENABLE_DIVERGENCE_SIGNALS = true;      // Дивергенции (самый сильный)
    private static final boolean ENABLE_CROSSOVER_SIGNALS = true;       // Пересечение %K и %D
    private static final boolean ENABLE_EXIT_SIGNALS = true;            // Выход из зон

    // Фильтры
    private static final boolean ENTRY_ONLY_IN_ZONES = true;            // Вход только в oversold/overbought
    private static final boolean REQUIRE_CONFIRMATION = false;         // Подтверждение от цены

    // Параметры входа
    private static final boolean ENTRY_AT_FIRST_MINUTE = true;          // Вход в 10:00

    // Управление капиталом
    private static final BigDecimal INITIAL_CAPITAL = new BigDecimal("1000000");
    private static final BigDecimal POSITION_SIZE_PERCENT = new BigDecimal("0.05");
    private static final BigDecimal STOP_LOSS_PERCENT = new BigDecimal("0.05");
    private static final int MAX_HOLDING_DAYS = 0;

    // ================================================
    // KAFKA КОНФИГУРАЦИЯ
    // ================================================

    private static final String QUOTES_SORTED_TOPIC = "quotes_stocks_sorted";
    private static final String LEVELS_TOPIC = "LCStochasticstock";

    private static final String REPORT_FILE = "logs/stochastic_report.txt";
    private static final String TRADES_LOG_FILE = "logs/stochasticstock_trades.txt";

    private static final DateTimeFormatter MINUTE_FORMATTER = DateTimeFormatter.ofPattern("yyyy-MM-dd HH:mm");

    @Value("${spring.kafka.bootstrap-servers:localhost:9092}")
    private String bootstrapServers;

    private final ObjectMapper objectMapper = new ObjectMapper()
            .registerModule(new JavaTimeModule())
            .disable(SerializationFeature.WRITE_DATES_AS_TIMESTAMPS);

    // Хранилище уровней Стохастика: Map<symbol, Map<date, StochasticLevel>>
    private final Map<String, Map<String, StochasticLevel>> levelsStore = new ConcurrentHashMap<>();

    private BigDecimal currentCapital = INITIAL_CAPITAL;
    private BigDecimal maxCapital = INITIAL_CAPITAL;
    private BigDecimal minCapital = INITIAL_CAPITAL;

    private final List<Trade> trades = new ArrayList<>();
    private final Map<String, Position> openPositions = new ConcurrentHashMap<>();

    // ========== БУФЕРИЗАЦИЯ МИНУТ ==========
    private final Map<String, List<MinuteCandle>> currentMinuteBuffer = new HashMap<>();
    private String currentMinute = null;
    private final AtomicLong minutesProcessed_total = new AtomicLong(0);
    private final AtomicLong minutesBuffered = new AtomicLong(0);

    private final AtomicLong divergenceSignals = new AtomicLong(0);
    private final AtomicLong crossoverSignals = new AtomicLong(0);
    private final AtomicLong exitSignals = new AtomicLong(0);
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
        log.info("📈 ========== ME: СТОХАСТИЧЕСКАЯ СТРАТЕГИЯ v3.0 (С БУФЕРИЗАЦИЕЙ МИНУТ) ==========");
        log.info("📅 Started at: {}", startTime.format(DateTimeFormatter.ofPattern("yyyy-MM-dd HH:mm:ss.SSS")));
        log.info("📋 Quotes topic (sorted): {}", QUOTES_SORTED_TOPIC);
        log.info("📋 Levels topic: {}", LEVELS_TOPIC);
        log.info("");
        log.info("⚙️ СИГНАЛЫ:");
        log.info("   DIVERGENCE_SIGNALS = {} (дивергенции - приоритет)", ENABLE_DIVERGENCE_SIGNALS);
        log.info("   CROSSOVER_SIGNALS = {} (пересечение %K и %D)", ENABLE_CROSSOVER_SIGNALS);
        log.info("   ENTRY_ONLY_IN_ZONES = {} (только в зонах 20/80)", ENTRY_ONLY_IN_ZONES);
        log.info("");
        log.info("💰 КАПИТАЛ:");
        log.info("   Начальный капитал: {}", INITIAL_CAPITAL);
        log.info("   Размер позиции: {}%", POSITION_SIZE_PERCENT.multiply(new BigDecimal("100")));
        log.info("   Стоп-лосс: {}%", STOP_LOSS_PERCENT.multiply(new BigDecimal("100")));
        log.info("");
        log.info("🔄 Режим: буферизация минут (все символы одной минуты обрабатываются вместе)");
        log.info("⚠️  ВСЕ ПОЗИЦИИ ЗАКРЫВАЮТСЯ ПРИ ЗАВЕРШЕНИИ (shutdown)!");
        log.info("⚠️  КАПИТАЛ ВОЗВРАЩАЕТСЯ НА СЧЁТ (closeAllPositions)!");

        initTradesLogFile();
        runSimulation();
    }

    private void initTradesLogFile() {
        try {
            new File("logs").mkdirs();
            try (PrintWriter writer = new PrintWriter(new FileWriter(TRADES_LOG_FILE, false))) {
                String separator = "=".repeat(160);
                writer.println(separator);
                writer.println("📊 ЖУРНАЛ СДЕЛОК - СТОХАСТИЧЕСКАЯ СТРАТЕГИЯ v3.0");
                writer.println("📅 Создан: " + LocalDateTime.now().format(DateTimeFormatter.ofPattern("yyyy-MM-dd HH:mm:ss")));
                writer.println("⚙️ Параметры: DIVERGENCE=" + ENABLE_DIVERGENCE_SIGNALS +
                        ", CROSSOVER=" + ENABLE_CROSSOVER_SIGNALS +
                        ", ZONE_FILTER=" + ENTRY_ONLY_IN_ZONES);
                writer.println(separator);
                writer.println();
                writer.printf("%-4s | %-12s | %-6s | %-12s | %-19s | %-19s | %-10s | %-10s | %-12s | %-8s | %s%n",
                        "№", "СИМВОЛ", "ТИП", "СИГНАЛ", "ВРЕМЯ ВХОДА", "ВРЕМЯ ВЫХОДА",
                        "ЦЕНА ВХ", "ЦЕНА ВЫХ", "ПРИБЫЛЬ", "K", "ДАТА");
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
            log.info("📥 Шаг 1/2: Загрузка уровней Стохастика из топика {}...", LEVELS_TOPIC);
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
        props.put(ConsumerConfig.GROUP_ID_CONFIG, "stochastic-loader-" + System.currentTimeMillis());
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

                            StochasticLevel level = new StochasticLevel();
                            level.date = date;
                            level.fastK = node.has("fast_k") ? new BigDecimal(node.get("fast_k").asText()) : null;
                            level.slowK = node.has("slow_k") ? new BigDecimal(node.get("slow_k").asText()) : null;
                            level.slowD = node.has("slow_d") ? new BigDecimal(node.get("slow_d").asText()) : null;
                            level.zone = node.has("zone") ? node.get("zone").asText() : "NEUTRAL";
                            level.crossedAbove = node.has("crossed_above") && node.get("crossed_above").asBoolean();
                            level.crossedBelow = node.has("crossed_below") && node.get("crossed_below").asBoolean();
                            level.exitedOversold = node.has("exited_oversold") && node.get("exited_oversold").asBoolean();
                            level.exitedOverbought = node.has("exited_overbought") && node.get("exited_overbought").asBoolean();
                            level.divergence = node.has("divergence") ? node.get("divergence").asText() : "NONE";
                            level.close = node.has("close") ? new BigDecimal(node.get("close").asText()) : null;

                            if (level.slowK == null) continue;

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

    /**
     * Потоковое чтение из Kafka с буферизацией по минуте
     */
    private void processMinutesFromSortedTopic() {
        Properties props = new Properties();
        props.put(ConsumerConfig.BOOTSTRAP_SERVERS_CONFIG, bootstrapServers);
        props.put(ConsumerConfig.GROUP_ID_CONFIG, "me-stochastic-v3-" + System.currentTimeMillis());
        props.put(ConsumerConfig.KEY_DESERIALIZER_CLASS_CONFIG, StringDeserializer.class.getName());
        props.put(ConsumerConfig.VALUE_DESERIALIZER_CLASS_CONFIG, StringDeserializer.class.getName());
        props.put(ConsumerConfig.AUTO_OFFSET_RESET_CONFIG, "earliest");
        props.put(ConsumerConfig.ENABLE_AUTO_COMMIT_CONFIG, "true");
        props.put(ConsumerConfig.FETCH_MAX_BYTES_CONFIG, "52428800");

        long startTs = System.currentTimeMillis();
        long lastLogTime = System.currentTimeMillis();

        try (KafkaConsumer<String, String> consumer = new KafkaConsumer<>(props)) {
            consumer.subscribe(Collections.singletonList(QUOTES_SORTED_TOPIC));

            while (true) {
                ConsumerRecords<String, String> records = consumer.poll(Duration.ofMillis(100));
                if (records.isEmpty()) {
                    // Если буфер не пуст и данных нет — обрабатываем остаток
                    if (currentMinuteBuffer != null && !currentMinuteBuffer.isEmpty()) {
                        log.info("⏸️ Нет новых данных, обрабатываем последнюю минуту...");
                        processMinuteBuffer(currentMinuteBuffer);
                        currentMinuteBuffer.clear();
                        currentMinute = null;
                    }
                    if (minutesProcessed_total.get() > 0) {
                        break;
                    }
                    continue;
                }

                for (ConsumerRecord<String, String> record : records) {
                    bufferAndProcess(record.value());
                }

                long now = System.currentTimeMillis();
                if (now - lastLogTime > 5000) {
                    lastLogTime = now;
                    log.info("📊 Прогресс: обработано {} минут, капитал: {}, дивергенций: {}, кроссоверов: {}",
                            String.format("%,d", minutesProcessed_total.get()),
                            currentCapital.setScale(2, RoundingMode.HALF_UP),
                            divergenceSignals.get(),
                            crossoverSignals.get());
                }
            }

            long totalTime = System.currentTimeMillis() - startTs;
            log.info("✅ Обработано {} минут за {} сек",
                    String.format("%,d", minutesProcessed_total.get()), totalTime / 1000);
        }
    }

    /**
     * Буферизация свечей по минуте и обработка при смене минуты
     */
    private void bufferAndProcess(String json) {
        try {
            JsonNode candle = objectMapper.readTree(json);

            String symbol = candle.has("symbol") ? candle.get("symbol").asText() : null;
            if (symbol == null) return;

            if (!candle.has("close") || !candle.has("begin")) return;
            BigDecimal currentPrice = new BigDecimal(candle.get("close").asText());

            String beginStr = candle.get("begin").asText();
            LocalDateTime candleTime = LocalDateTime.parse(beginStr,
                    DateTimeFormatter.ofPattern("yyyy-MM-dd HH:mm:ss"));
            String minuteKey = candleTime.format(MINUTE_FORMATTER);

            // Сохраняем последнюю цену для символа
            lastPrices.put(symbol, currentPrice);

            // Инициализация первой минуты
            if (currentMinute == null) {
                currentMinute = minuteKey;
            }

            // Смена минуты → обрабатываем накопленный буфер
            if (!minuteKey.equals(currentMinute)) {
                processMinuteBuffer(currentMinuteBuffer);
                currentMinuteBuffer.clear();
                currentMinute = minuteKey;
                minutesProcessed_total.incrementAndGet();
            }

            // Добавляем свечу в буфер текущей минуты
            MinuteCandle minuteCandle = new MinuteCandle();
            minuteCandle.symbol = symbol;
            minuteCandle.price = currentPrice;
            minuteCandle.time = candleTime;
            minuteCandle.rawJson = json;
            currentMinuteBuffer.computeIfAbsent(symbol, k -> new ArrayList<>()).add(minuteCandle);

        } catch (Exception e) {
            log.debug("Error buffering minute: {}", e.getMessage());
        }
    }

    /**
     * Обработка всех свечей накопленной минуты
     * ВСЕ символы минуты обрабатываются ЗДЕСЬ синхронно
     */
    private void processMinuteBuffer(Map<String, List<MinuteCandle>> minuteBuffer) {
        if (minuteBuffer.isEmpty()) return;

        // Получаем время минуты (из любой свечи, они все одинаковые)
        String minuteTimeStr = null;
        for (List<MinuteCandle> candles : minuteBuffer.values()) {
            if (!candles.isEmpty()) {
                minuteTimeStr = candles.get(0).time.format(MINUTE_FORMATTER);
                break;
            }
        }

        if (minuteTimeStr == null) return;

        log.debug("🔄 Обработка минуты: {} ({} символов)", minuteTimeStr, minuteBuffer.size());

        // Проходим по ВСЕМ символам минуты и принимаем решения
        for (Map.Entry<String, List<MinuteCandle>> entry : minuteBuffer.entrySet()) {
            String symbol = entry.getKey();
            List<MinuteCandle> candles = entry.getValue();

            // Берём последнюю свечу минуты (или единственную)
            MinuteCandle candle = candles.get(candles.size() - 1);
            LocalDateTime time = candle.time;

            lastProcessedMinute = time;

            Map<String, StochasticLevel> symbolLevels = levelsStore.get(symbol);
            if (symbolLevels == null || symbolLevels.isEmpty()) {
                minutesSkippedNoLevels.incrementAndGet();
                continue;
            }

            StochasticLevel yesterdayLevel = null;
            LocalDate yesterdayDate = time.toLocalDate().minusDays(1);
            for (int offset = 1; offset <= 5; offset++) {
                LocalDate checkDate = time.toLocalDate().minusDays(offset);
                StochasticLevel level = symbolLevels.get(checkDate.toString());
                if (level != null) {
                    yesterdayLevel = level;
                    break;
                }
            }

            if (yesterdayLevel == null) {
                minutesSkippedNoLevels.incrementAndGet();
                continue;
            }

            Position position = openPositions.get(symbol);

            // Стоп-лосс
            if (position != null) {
                if (checkStopLoss(position, candle.price, time)) {
                    continue;
                }

                if (MAX_HOLDING_DAYS > 0) {
                    long daysHeld = Duration.between(position.openTime, time).toDays();
                    if (daysHeld >= MAX_HOLDING_DAYS) {
                        closeByTimeout(position, candle.price, time);
                        continue;
                    }
                }
            }

            boolean isEntryTime = !ENTRY_AT_FIRST_MINUTE ||
                    (time.getHour() == 10 && time.getMinute() == 0);

            // НЕТ ПОЗИЦИИ - проверяем сигналы
            if (position == null && isEntryTime) {
                BigDecimal positionSize = getPositionSize();
                if (currentCapital.compareTo(positionSize) >= 0) {

                    // 1. ДИВЕРГЕНЦИЯ (самый сильный сигнал - без фильтрации по зонам)
                    if (ENABLE_DIVERGENCE_SIGNALS && "BULLISH".equals(yesterdayLevel.divergence)) {
                        executeLong(symbol, candle.price, time, positionSize, "DIVERGENCE_BULLISH", yesterdayLevel);
                        divergenceSignals.incrementAndGet();
                        continue;
                    }
                    if (ENABLE_DIVERGENCE_SIGNALS && "BEARISH".equals(yesterdayLevel.divergence)) {
                        executeShort(symbol, candle.price, time, positionSize, "DIVERGENCE_BEARISH", yesterdayLevel);
                        divergenceSignals.incrementAndGet();
                        continue;
                    }

                    // 2. ПЕРЕСЕЧЕНИЕ %K И %D В ЗОНАХ
                    if (ENABLE_CROSSOVER_SIGNALS) {
                        boolean isZoneOk = !ENTRY_ONLY_IN_ZONES || "OVERSOLD".equals(yesterdayLevel.zone) || "OVERBOUGHT".equals(yesterdayLevel.zone);

                        if (yesterdayLevel.crossedAbove && isZoneOk) {
                            executeLong(symbol, candle.price, time, positionSize, "CROSSOVER_UP", yesterdayLevel);
                            crossoverSignals.incrementAndGet();
                            continue;
                        }
                        if (yesterdayLevel.crossedBelow && isZoneOk) {
                            executeShort(symbol, candle.price, time, positionSize, "CROSSOVER_DOWN", yesterdayLevel);
                            crossoverSignals.incrementAndGet();
                            continue;
                        }
                    }

                    // 3. ВЫХОД ИЗ ЗОН OVERSOLD/OVERBOUGHT
                    if (ENABLE_EXIT_SIGNALS) {
                        if (yesterdayLevel.exitedOversold) {
                            executeLong(symbol, candle.price, time, positionSize, "EXIT_OVERSOLD", yesterdayLevel);
                            exitSignals.incrementAndGet();
                            continue;
                        }
                        if (yesterdayLevel.exitedOverbought) {
                            executeShort(symbol, candle.price, time, positionSize, "EXIT_OVERBOUGHT", yesterdayLevel);
                            exitSignals.incrementAndGet();
                            continue;
                        }
                    }
                }
            }

            // ВЫХОД из позиции (по противоположным сигналам)
            if (position != null) {
                LocalDate currentDate = time.toLocalDate();
                StochasticLevel todayLevel = symbolLevels.get(currentDate.toString());

                if (todayLevel != null && position.type.equals("LONG")) {
                    if (("OVERBOUGHT".equals(todayLevel.zone)) ||
                            ("BEARISH".equals(todayLevel.divergence))) {
                        closeLong(position, candle.price, time, "SIGNAL_REVERSAL");
                        continue;
                    }
                }

                if (todayLevel != null && position.type.equals("SHORT")) {
                    if (("OVERSOLD".equals(todayLevel.zone)) ||
                            ("BULLISH".equals(todayLevel.divergence))) {
                        closeShort(position, candle.price, time, "SIGNAL_REVERSAL");
                        continue;
                    }
                }
            }
        }

        minutesBuffered.incrementAndGet();
        if (minutesBuffered.get() % 1000 == 0) {
            log.info("📊 Обработано минут: {}, дивергенций: {}, кроссоверов: {}, капитал={}",
                    String.format("%,d", minutesBuffered.get()),
                    divergenceSignals.get(),
                    crossoverSignals.get(),
                    currentCapital.setScale(2, RoundingMode.HALF_UP));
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
                        time.toLocalDate().toString(), position.size, position.openTime, time, position.kValue, "STOP_LOSS");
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
                        time.toLocalDate().toString(), position.size, position.openTime, time, position.kValue, "STOP_LOSS");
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
                time.toLocalDate().toString(), position.size, position.openTime, time, position.kValue, "TIMEOUT");
        openPositions.remove(position.symbol);
        updateCapitalStats();
    }

    private void executeLong(String symbol, BigDecimal price, LocalDateTime time, BigDecimal size, String signal, StochasticLevel level) {
        openPositions.put(symbol, new Position(symbol, "LONG", price, size, time, level.slowK));
        currentCapital = currentCapital.subtract(size);
        updateCapitalStats();
        log.info("🔵 LONG {} [{}]: цена={}, K={}, размер={}, капитал={}",
                symbol, signal, price, level.slowK.setScale(2, RoundingMode.HALF_UP),
                size, currentCapital.setScale(2, RoundingMode.HALF_UP));
    }

    private void executeShort(String symbol, BigDecimal price, LocalDateTime time, BigDecimal size, String signal, StochasticLevel level) {
        openPositions.put(symbol, new Position(symbol, "SHORT", price, size, time, level.slowK));
        currentCapital = currentCapital.subtract(size);
        updateCapitalStats();
        log.info("🔴 SHORT {} [{}]: цена={}, K={}, размер={}, капитал={}",
                symbol, signal, price, level.slowK.setScale(2, RoundingMode.HALF_UP),
                size, currentCapital.setScale(2, RoundingMode.HALF_UP));
    }

    private void closeLong(Position position, BigDecimal price, LocalDateTime time, String reason) {
        BigDecimal profitPercent = price.subtract(position.entryPrice).divide(position.entryPrice, 4, RoundingMode.HALF_UP);
        BigDecimal profitAmount = position.size.multiply(profitPercent);
        currentCapital = currentCapital.add(position.size).add(profitAmount);
        recordTrade(position.symbol, "LONG", position.entryPrice, price, profitAmount,
                time.toLocalDate().toString(), position.size, position.openTime, time, position.kValue, reason);
        openPositions.remove(position.symbol);
        updateCapitalStats();
    }

    private void closeShort(Position position, BigDecimal price, LocalDateTime time, String reason) {
        BigDecimal profitPercent = position.entryPrice.subtract(price).divide(position.entryPrice, 4, RoundingMode.HALF_UP);
        BigDecimal profitAmount = position.size.multiply(profitPercent);
        currentCapital = currentCapital.add(position.size).add(profitAmount);
        recordTrade(position.symbol, "SHORT", position.entryPrice, price, profitAmount,
                time.toLocalDate().toString(), position.size, position.openTime, time, position.kValue, reason);
        openPositions.remove(position.symbol);
        updateCapitalStats();
    }

    private void recordTrade(String symbol, String type, BigDecimal entryPrice, BigDecimal exitPrice,
                             BigDecimal profit, String date, BigDecimal size,
                             LocalDateTime buyTime, LocalDateTime sellTime, BigDecimal kValue, String reason) {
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
        trade.kValue = kValue != null ? kValue : BigDecimal.ZERO;
        trade.reason = reason;
        trades.add(trade);

        try (PrintWriter writer = new PrintWriter(new FileWriter(TRADES_LOG_FILE, true))) {
            String buyTimeStr = buyTime != null ? formatTime(buyTime) : "N/A";
            String sellTimeStr = sellTime != null ? formatTime(sellTime) : "OPEN";
            String kStr = trade.kValue.compareTo(BigDecimal.ZERO) != 0 ? trade.kValue.setScale(2, RoundingMode.HALF_UP).toString() : "N/A";

            writer.printf("%-4d | %-12s | %-6s | %-12s | %-19s | %-19s | %-10.2f | %-10.2f | %+12.2f | %-8s | %s%n",
                    trade.id, trade.symbol, trade.type, trade.reason, buyTimeStr, sellTimeStr,
                    trade.entryPrice, trade.exitPrice, trade.profit, kStr, trade.date);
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
     * Деньги возвращаются на счёт
     */
    private void closeAllPositions() {
        if (openPositions.isEmpty()) {
            log.info("🔒 Нет открытых позиций для конвертации");
            return;
        }

        log.info("🔒 Конвертация {} открытых позиций в капитал по последней цене...", openPositions.size());
        LocalDateTime now = LocalDateTime.now();

        int closedWithLastPrice = 0;
        int closedWithEntryPrice = 0;

        for (Map.Entry<String, Position> entry : openPositions.entrySet()) {
            Position position = entry.getValue();

            BigDecimal finalPrice = getLastPriceForSymbol(position.symbol);
            String priceSource;

            if (finalPrice != null) {
                priceSource = "последняя цена минуты";
                closedWithLastPrice++;
            } else {
                finalPrice = position.entryPrice;
                priceSource = "ЦЕНА ВХОДА (нет данных)";
                closedWithEntryPrice++;
                log.warn("   ⚠️ Не найдена последняя цена для {}, использую цену входа = {}. Позиция будет закрыта без прибыли/убытка.",
                        position.symbol, finalPrice);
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
                    now.toLocalDate().toString(), position.size, position.openTime, now, position.kValue,
                    "FORCED_CLOSE (" + priceSource + ")");

            log.info("   💰 Конвертация {} {}: вход={}, финал={} ({}), прибыль={}, капитал после={}",
                    position.symbol, position.type,
                    position.entryPrice, finalPrice, priceSource,
                    profit.setScale(2, RoundingMode.HALF_UP),
                    currentCapital.setScale(2, RoundingMode.HALF_UP));
        }

        openPositions.clear();
        updateCapitalStats();

        log.info("✅ Все позиции конвертированы. Итоговый капитал: {}", currentCapital.setScale(2, RoundingMode.HALF_UP));
        log.info("   📊 Статистика закрытия: {} позиций по последней цене, {} позиций по цене входа (нет данных)",
                closedWithLastPrice, closedWithEntryPrice);
    }

    @PreDestroy
    public void shutdown() {
        log.info("🛑 Завершение работы MEStochastic v3.0...");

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
                writer.println("📈 СТРАТЕГИЯ СТОХАСТИКА v3.0 - ОТЧЁТ");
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
                writer.println("   Обработано минут:      " + String.format("%,d", minutesBuffered.get()));
                writer.println("   Дивергенций:           " + divergenceSignals.get());
                writer.println("   Кроссоверов:           " + crossoverSignals.get());
                writer.println("   Выходов из зон:        " + exitSignals.get());
                writer.println("   Стоп-лосс сработал:    " + stopLossExecuted.get());
                writer.println("   Всего сделок:          " + trades.size());
                long profitable = trades.stream().filter(t -> t.profit.compareTo(BigDecimal.ZERO) > 0).count();
                writer.println("   Win rate:              " + (trades.isEmpty() ? 0 : profitable * 100 / trades.size()) + "%");
                writer.println(separator);
            }
        } catch (Exception e) {
            log.error("Failed to save report: {}", e.getMessage());
        }
    }

    private void printReport() {
        String separator = "=".repeat(80);
        log.info(separator);
        log.info("📈 СТРАТЕГИЯ СТОХАСТИКА v3.0 - ИТОГИ");
        log.info(separator);
        log.info("   Финальный капитал: {}", currentCapital.setScale(2, RoundingMode.HALF_UP));
        BigDecimal totalReturn = currentCapital.subtract(INITIAL_CAPITAL);
        BigDecimal percentReturn = totalReturn.multiply(new BigDecimal("100")).divide(INITIAL_CAPITAL, 2, RoundingMode.HALF_UP);
        log.info("   Общая прибыль: {} ({}%)", totalReturn.setScale(2, RoundingMode.HALF_UP), percentReturn);
        log.info("   Всего сделок: {}", trades.size());
        log.info("   Из них по дивергенциям: {}", divergenceSignals.get());
        long profitable = trades.stream().filter(t -> t.profit.compareTo(BigDecimal.ZERO) > 0).count();
        log.info("   Win rate: {}%", (trades.isEmpty() ? 0 : profitable * 100 / trades.size()));
        if (isBankrupt) log.info("   💀 БАНКРОТСТВО на дате: {}", bankruptcyDate);
        log.info(separator);
        log.info("💰 ДЕНЬГИ ВОЗВРАЩЕНЫ НА СЧЁТ: {}", currentCapital.setScale(2, RoundingMode.HALF_UP));
    }

    // ==================== ВНУТРЕННИЕ КЛАССЫ ====================

    private static class MinuteCandle {
        String symbol;
        BigDecimal price;
        LocalDateTime time;
        String rawJson;
    }

    private static class StochasticLevel {
        String date;
        BigDecimal fastK;
        BigDecimal slowK;
        BigDecimal slowD;
        String zone;
        boolean crossedAbove;
        boolean crossedBelow;
        boolean exitedOversold;
        boolean exitedOverbought;
        String divergence;
        BigDecimal close;
    }

    private static class Position {
        final String symbol;
        final String type;
        final BigDecimal entryPrice;
        final BigDecimal size;
        final LocalDateTime openTime;
        final BigDecimal kValue;

        Position(String symbol, String type, BigDecimal entryPrice, BigDecimal size,
                 LocalDateTime openTime, BigDecimal kValue) {
            this.symbol = symbol;
            this.type = type;
            this.entryPrice = entryPrice;
            this.size = size;
            this.openTime = openTime;
            this.kValue = kValue;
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
        BigDecimal kValue;
        String reason;
    }
}