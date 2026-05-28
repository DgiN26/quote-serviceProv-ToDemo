// Файл: MEIshimoku.java
// Путь: com.example.quote_service.kafka.Ishimoku.MEIshimoku

package com.example.quote_service.kafka.Ishimoku;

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
 * MEIshimoku - Минутный исполнитель для стратегии Ишимоку
 *
 * ВЕРСИЯ 2.0: ИСПОЛЬЗУЕТ КОМБИНИРОВАННЫЕ СИГНАЛЫ ИЗ LSIshimoku
 *
 * ЧТО ДЕЛАЕТ:
 * - Читает отсортированные минуты из "quotes_sorted"
 * - Загружает комбинированные уровни Ишимоку из "LSIshimoku"
 * - Принимает торговые решения на основе combined_signal из LC
 *
 * КОМБИНИРОВАННЫЕ СИГНАЛЫ (из LSIshimoku):
 * - STRONG_BUY  → Golden Cross + недельная цена ВЫШЕ облака
 * - STRONG_SELL → Death Cross + недельная цена НИЖЕ облака
 * - WEAK_BUY   → Golden Cross (без недельного подтверждения)
 * - WEAK_SELL  → Death Cross (без недельного подтверждения)
 * - NONE       → нет сигнала
 *
 * ПРИОРИТЕТ СИГНАЛОВ:
 * 1. STRONG_BUY / STRONG_SELL → немедленный вход
 * 2. WEAK_BUY / WEAK_SELL     → вход только если разрешены слабые сигналы
 *
 * ВЫХОД:
 * - При смене сигнала на противоположный
 * - При FORCED_CLOSE в shutdown (все позиции конвертируются в капитал)
 */
//@Component
public class MEIshimoku {

    private static final Logger log = LoggerFactory.getLogger(MEIshimoku.class);

    // ================================================
    // НАСТРОЙКИ СТРАТЕГИИ ИШИМОКУ
    // ================================================

    // Сигналы
    private static final boolean ENABLE_STRONG_SIGNALS = true;       // STRONG_BUY / STRONG_SELL
    private static final boolean ENABLE_WEAK_SIGNALS = false;        // WEAK_BUY / WEAK_SELL (опционально)

    // Параметры входа
    private static final boolean ENTRY_AT_FIRST_MINUTE = true;       // Вход в 10:00

    // Управление капиталом
    private static final BigDecimal INITIAL_CAPITAL = new BigDecimal("1000000");
    private static final BigDecimal POSITION_SIZE_PERCENT = new BigDecimal("0.05");
    private static final BigDecimal STOP_LOSS_PERCENT = new BigDecimal("0.05");
    private static final int MAX_HOLDING_DAYS = 0;

    // ================================================
    // KAFKA КОНФИГУРАЦИЯ
    // ================================================

    private static final String QUOTES_SORTED_TOPIC = "quotes_sorted";
    private static final String LEVELS_TOPIC = "LSIshimoku";

    private static final String REPORT_FILE = "logs/ishimoku_report.txt";
    private static final String TRADES_LOG_FILE = "logs/ishimoku_trades.txt";

    @Value("${spring.kafka.bootstrap-servers:localhost:9092}")
    private String bootstrapServers;

    private final ObjectMapper objectMapper = new ObjectMapper()
            .registerModule(new JavaTimeModule())
            .disable(SerializationFeature.WRITE_DATES_AS_TIMESTAMPS);

    // Хранилище уровней Ишимоку: Map<symbol, Map<date, IchimokuLevel>>
    private final Map<String, Map<String, IchimokuLevel>> levelsStore = new ConcurrentHashMap<>();

    // Хранилище последних цен для каждого символа (для корректного закрытия)
    private final Map<String, BigDecimal> lastPrices = new ConcurrentHashMap<>();

    private BigDecimal currentCapital = INITIAL_CAPITAL;
    private BigDecimal maxCapital = INITIAL_CAPITAL;
    private BigDecimal minCapital = INITIAL_CAPITAL;

    private final List<Trade> trades = new ArrayList<>();
    private final Map<String, Position> openPositions = new ConcurrentHashMap<>();

    private final AtomicLong minutesProcessed = new AtomicLong(0);
    private final AtomicLong strongBuySignals = new AtomicLong(0);
    private final AtomicLong strongSellSignals = new AtomicLong(0);
    private final AtomicLong weakBuySignals = new AtomicLong(0);
    private final AtomicLong weakSellSignals = new AtomicLong(0);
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
        log.info("📈 ========== ME: ИШИМОКУ СТРАТЕГИЯ v2.0 (КОМБИНИРОВАННЫЕ СИГНАЛЫ) ==========");
        log.info("📅 Started at: {}", startTime.format(DateTimeFormatter.ofPattern("yyyy-MM-dd HH:mm:ss.SSS")));
        log.info("📋 Quotes topic (sorted): {}", QUOTES_SORTED_TOPIC);
        log.info("📋 Levels topic: {}", LEVELS_TOPIC);
        log.info("");
        log.info("⚙️ СИГНАЛЫ ИШИМОКУ (из LSIshimoku):");
        log.info("   ENABLE_STRONG_SIGNALS = {} (STRONG_BUY / STRONG_SELL)", ENABLE_STRONG_SIGNALS);
        log.info("   ENABLE_WEAK_SIGNALS   = {} (WEAK_BUY / WEAK_SELL)", ENABLE_WEAK_SIGNALS);
        log.info("");
        log.info("📊 КОМБИНИРОВАННЫЕ СИГНАЛЫ:");
        log.info("   STRONG_BUY  = Golden Cross + недельная цена ВЫШЕ облака");
        log.info("   STRONG_SELL = Death Cross + недельная цена НИЖЕ облака");
        log.info("   WEAK_BUY    = Golden Cross (без недельного подтверждения)");
        log.info("   WEAK_SELL   = Death Cross (без недельного подтверждения)");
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
                String separator = "=".repeat(160);
                writer.println(separator);
                writer.println("📊 ЖУРНАЛ СДЕЛОК - СТРАТЕГИЯ ИШИМОКУ v2.0");
                writer.println("📅 Создан: " + LocalDateTime.now().format(DateTimeFormatter.ofPattern("yyyy-MM-dd HH:mm:ss")));
                writer.println("⚙️ Параметры: STRONG_SIGNALS=" + ENABLE_STRONG_SIGNALS +
                        ", WEAK_SIGNALS=" + ENABLE_WEAK_SIGNALS +
                        ", STOP=" + STOP_LOSS_PERCENT.multiply(new BigDecimal("100")) + "%");
                writer.println(separator);
                writer.println();
                writer.printf("%-4s | %-12s | %-6s | %-14s | %-19s | %-19s | %-10s | %-10s | %-12s | %-10s | %-10s | %s%n",
                        "№", "СИМВОЛ", "ТИП", "СИГНАЛ", "ВРЕМЯ ВХОДА", "ВРЕМЯ ВЫХОДА",
                        "ЦЕНА ВХ", "ЦЕНА ВЫХ", "ПРИБЫЛЬ", "Tenkan", "Неделя", "ДАТА");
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
            log.info("📥 Шаг 1/2: Загрузка уровней Ишимоку из топика {}...", LEVELS_TOPIC);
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
        props.put(ConsumerConfig.GROUP_ID_CONFIG, "ishimoku-loader-" + System.currentTimeMillis());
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

                            IchimokuLevel level = new IchimokuLevel();
                            level.date = date;

                            // Дневные линии
                            level.tenkan = node.has("tenkan") ? new BigDecimal(node.get("tenkan").asText()) : null;
                            level.kijun = node.has("kijun") ? new BigDecimal(node.get("kijun").asText()) : null;
                            level.senkouA = node.has("senkou_a") ? new BigDecimal(node.get("senkou_a").asText()) : null;
                            level.senkouB = node.has("senkou_b") ? new BigDecimal(node.get("senkou_b").asText()) : null;
                            level.close = node.has("close") ? new BigDecimal(node.get("close").asText()) : null;
                            level.dailyCloudPosition = node.has("daily_cloud_position") ? node.get("daily_cloud_position").asText() : "UNKNOWN";
                            level.dailyTKCross = node.has("daily_tk_cross") ? node.get("daily_tk_cross").asText() : "NONE";

                            // Недельные линии (глобальный фильтр)
                            level.weeklyTenkan = node.has("weekly_tenkan") ? new BigDecimal(node.get("weekly_tenkan").asText()) : null;
                            level.weeklyKijun = node.has("weekly_kijun") ? new BigDecimal(node.get("weekly_kijun").asText()) : null;
                            level.weeklySenkouA = node.has("weekly_senkou_a") ? new BigDecimal(node.get("weekly_senkou_a").asText()) : null;
                            level.weeklySenkouB = node.has("weekly_senkou_b") ? new BigDecimal(node.get("weekly_senkou_b").asText()) : null;
                            level.weeklyCloudPosition = node.has("weekly_cloud_position") ? node.get("weekly_cloud_position").asText() : "UNKNOWN";
                            level.weeklyTKCross = node.has("weekly_tk_cross") ? node.get("weekly_tk_cross").asText() : "NONE";
                            level.weeklyTrendFilter = node.has("weekly_trend_filter") ? node.get("weekly_trend_filter").asText() : "NEUTRAL";

                            // КОМБИНИРОВАННЫЙ СИГНАЛ (САМОЕ ВАЖНОЕ!)
                            level.combinedSignal = node.has("combined_signal") ? node.get("combined_signal").asText() : "NONE";

                            if (level.tenkan == null || level.kijun == null) continue;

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
                log.warn("   ⚠️ Убедитесь, что LSIshimoku запущен и обработал дневные и недельные свечи");
            } else {
                log.info("   ✅ Загружено {} уровней", String.format("%,d", levelsLoaded));
            }
        }
    }

    private void processMinutesFromSortedTopic() {
        Properties props = new Properties();
        props.put(ConsumerConfig.BOOTSTRAP_SERVERS_CONFIG, bootstrapServers);
        props.put(ConsumerConfig.GROUP_ID_CONFIG, "me-ishimoku-" + System.currentTimeMillis());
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
                        log.info("   📊 Обработано: {} минут, капитал: {}, STRONG BUY: {}, STRONG SELL: {}, открыто: {}",
                                String.format("%,d", processed),
                                currentCapital.setScale(2, RoundingMode.HALF_UP),
                                strongBuySignals.get(),
                                strongSellSignals.get(),
                                openPositions.size());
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

            // Сохраняем последнюю цену для символа (для forced close)
            lastPrices.put(symbol, currentPrice);

            Map<String, IchimokuLevel> symbolLevels = levelsStore.get(symbol);
            if (symbolLevels == null || symbolLevels.isEmpty()) {
                minutesSkippedNoLevels.incrementAndGet();
                return;
            }

            // Берём уровни за вчера (сигнал по вчерашнему дню)
            IchimokuLevel yesterdayLevel = null;
            LocalDate yesterdayDate = candleTime.toLocalDate().minusDays(1);
            for (int offset = 1; offset <= 5; offset++) {
                LocalDate checkDate = candleTime.toLocalDate().minusDays(offset);
                IchimokuLevel level = symbolLevels.get(checkDate.toString());
                if (level != null) {
                    yesterdayLevel = level;
                    break;
                }
            }

            if (yesterdayLevel == null) {
                minutesSkippedNoLevels.incrementAndGet();
                return;
            }

            // Берём уровни за сегодня (для выхода)
            IchimokuLevel todayLevel = symbolLevels.get(currentDateStr);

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

            // ================================================
            // НЕТ ПОЗИЦИИ - проверяем комбинированные сигналы из LC
            // ================================================
            if (position == null) {
                boolean isEntryTime = !ENTRY_AT_FIRST_MINUTE ||
                        (candleTime.getHour() == 10 && candleTime.getMinute() == 0);

                if (isEntryTime) {
                    BigDecimal positionSize = getPositionSize();
                    if (currentCapital.compareTo(positionSize) >= 0) {
                        String signal = yesterdayLevel.combinedSignal;

                        // 1. STRONG BUY (Golden Cross + недельное облако)
                        if (ENABLE_STRONG_SIGNALS && "STRONG_BUY".equals(signal)) {
                            executeLong(symbol, currentPrice, candleTime, positionSize, "STRONG_BUY", yesterdayLevel);
                            strongBuySignals.incrementAndGet();
                            return;
                        }

                        // 2. STRONG SELL (Death Cross + недельное облако)
                        if (ENABLE_STRONG_SIGNALS && "STRONG_SELL".equals(signal)) {
                            executeShort(symbol, currentPrice, candleTime, positionSize, "STRONG_SELL", yesterdayLevel);
                            strongSellSignals.incrementAndGet();
                            return;
                        }

                        // 3. WEAK BUY (Golden Cross без недельного подтверждения)
                        if (ENABLE_WEAK_SIGNALS && "WEAK_BUY".equals(signal)) {
                            executeLong(symbol, currentPrice, candleTime, positionSize, "WEAK_BUY", yesterdayLevel);
                            weakBuySignals.incrementAndGet();
                            return;
                        }

                        // 4. WEAK SELL (Death Cross без недельного подтверждения)
                        if (ENABLE_WEAK_SIGNALS && "WEAK_SELL".equals(signal)) {
                            executeShort(symbol, currentPrice, candleTime, positionSize, "WEAK_SELL", yesterdayLevel);
                            weakSellSignals.incrementAndGet();
                            return;
                        }
                    }
                }
            }

            // ================================================
            // ВЫХОД из позиции (по противоположному сигналу)
            // ================================================
            if (position != null && todayLevel != null) {
                String todaySignal = todayLevel.combinedSignal;
                String yesterdaySignal = yesterdayLevel.combinedSignal;

                // Выход при смене сигнала на противоположный
                if (position.type.equals("LONG")) {
                    if ("STRONG_SELL".equals(todaySignal) || "WEAK_SELL".equals(todaySignal) ||
                            ("STRONG_BUY".equals(yesterdaySignal) && "NONE".equals(todaySignal))) {
                        closeLong(position, currentPrice, candleTime, "SIGNAL_REVERSAL");
                        return;
                    }
                }

                if (position.type.equals("SHORT")) {
                    if ("STRONG_BUY".equals(todaySignal) || "WEAK_BUY".equals(todaySignal) ||
                            ("STRONG_SELL".equals(yesterdaySignal) && "NONE".equals(todaySignal))) {
                        closeShort(position, currentPrice, candleTime, "SIGNAL_REVERSAL");
                        return;
                    }
                }

                // Выход при входе в облако (цена внутри облака)
                if (position.type.equals("LONG") && "INSIDE".equals(todayLevel.dailyCloudPosition) &&
                        !"INSIDE".equals(yesterdayLevel.dailyCloudPosition)) {
                    closeLong(position, currentPrice, candleTime, "CLOUD_ENTER");
                    return;
                }

                if (position.type.equals("SHORT") && "INSIDE".equals(todayLevel.dailyCloudPosition) &&
                        !"INSIDE".equals(yesterdayLevel.dailyCloudPosition)) {
                    closeShort(position, currentPrice, candleTime, "CLOUD_ENTER");
                    return;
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
                        time.toLocalDate().toString(), position.size, position.openTime, time, position.tenkan, position.weeklyTenkan, "STOP_LOSS");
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
                        time.toLocalDate().toString(), position.size, position.openTime, time, position.tenkan, position.weeklyTenkan, "STOP_LOSS");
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
                time.toLocalDate().toString(), position.size, position.openTime, time, position.tenkan, position.weeklyTenkan, "TIMEOUT");
        openPositions.remove(position.symbol);
        updateCapitalStats();
    }

    private void executeLong(String symbol, BigDecimal price, LocalDateTime time, BigDecimal size, String signal, IchimokuLevel level) {
        openPositions.put(symbol, new Position(symbol, "LONG", price, size, time, level.tenkan, level.weeklyTenkan));
        currentCapital = currentCapital.subtract(size);
        updateCapitalStats();
        log.info("🔵 LONG {} [{}]: цена={}, Tenkan={}, Недельный Tenkan={}, капитал={}",
                symbol, signal, price,
                level.tenkan.setScale(2, RoundingMode.HALF_UP),
                level.weeklyTenkan != null ? level.weeklyTenkan.setScale(2, RoundingMode.HALF_UP) : "N/A",
                currentCapital.setScale(2, RoundingMode.HALF_UP));
    }

    private void executeShort(String symbol, BigDecimal price, LocalDateTime time, BigDecimal size, String signal, IchimokuLevel level) {
        openPositions.put(symbol, new Position(symbol, "SHORT", price, size, time, level.tenkan, level.weeklyTenkan));
        currentCapital = currentCapital.subtract(size);
        updateCapitalStats();
        log.info("🔴 SHORT {} [{}]: цена={}, Tenkan={}, Недельный Tenkan={}, капитал={}",
                symbol, signal, price,
                level.tenkan.setScale(2, RoundingMode.HALF_UP),
                level.weeklyTenkan != null ? level.weeklyTenkan.setScale(2, RoundingMode.HALF_UP) : "N/A",
                currentCapital.setScale(2, RoundingMode.HALF_UP));
    }

    private void closeLong(Position position, BigDecimal price, LocalDateTime time, String reason) {
        BigDecimal profitPercent = price.subtract(position.entryPrice).divide(position.entryPrice, 4, RoundingMode.HALF_UP);
        BigDecimal profitAmount = position.size.multiply(profitPercent);
        currentCapital = currentCapital.add(position.size).add(profitAmount);
        recordTrade(position.symbol, "LONG", position.entryPrice, price, profitAmount,
                time.toLocalDate().toString(), position.size, position.openTime, time, position.tenkan, position.weeklyTenkan, reason);
        openPositions.remove(position.symbol);
        updateCapitalStats();
    }

    private void closeShort(Position position, BigDecimal price, LocalDateTime time, String reason) {
        BigDecimal profitPercent = position.entryPrice.subtract(price).divide(position.entryPrice, 4, RoundingMode.HALF_UP);
        BigDecimal profitAmount = position.size.multiply(profitPercent);
        currentCapital = currentCapital.add(position.size).add(profitAmount);
        recordTrade(position.symbol, "SHORT", position.entryPrice, price, profitAmount,
                time.toLocalDate().toString(), position.size, position.openTime, time, position.tenkan, position.weeklyTenkan, reason);
        openPositions.remove(position.symbol);
        updateCapitalStats();
    }

    private void recordTrade(String symbol, String type, BigDecimal entryPrice, BigDecimal exitPrice,
                             BigDecimal profit, String date, BigDecimal size,
                             LocalDateTime buyTime, LocalDateTime sellTime,
                             BigDecimal tenkan, BigDecimal weeklyTenkan, String reason) {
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
        trade.tenkan = tenkan != null ? tenkan : BigDecimal.ZERO;
        trade.weeklyTenkan = weeklyTenkan != null ? weeklyTenkan : BigDecimal.ZERO;
        trade.reason = reason;
        trades.add(trade);

        try (PrintWriter writer = new PrintWriter(new FileWriter(TRADES_LOG_FILE, true))) {
            String buyTimeStr = buyTime != null ? formatTime(buyTime) : "N/A";
            String sellTimeStr = sellTime != null ? formatTime(sellTime) : "OPEN";
            String tenkanStr = trade.tenkan.compareTo(BigDecimal.ZERO) != 0 ? trade.tenkan.setScale(2, RoundingMode.HALF_UP).toString() : "N/A";
            String weeklyTenkanStr = trade.weeklyTenkan.compareTo(BigDecimal.ZERO) != 0 ? trade.weeklyTenkan.setScale(2, RoundingMode.HALF_UP).toString() : "N/A";

            writer.printf("%-4d | %-12s | %-6s | %-14s | %-19s | %-19s | %-10.2f | %-10.2f | %+12.2f | %-10s | %-10s | %s%n",
                    trade.id, trade.symbol, trade.type, trade.reason, buyTimeStr, sellTimeStr,
                    trade.entryPrice, trade.exitPrice, trade.profit, tenkanStr, weeklyTenkanStr, trade.date);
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
                    position.tenkan, position.weeklyTenkan, "FORCED_CLOSE");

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
        log.info("🛑 Завершение работы MEIshimoku v2.0...");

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
                writer.println("📈 СТРАТЕГИЯ ИШИМОКУ v2.0 - ОТЧЁТ");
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
                writer.println("   STRONG BUY сигналов:   " + strongBuySignals.get());
                writer.println("   STRONG SELL сигналов:  " + strongSellSignals.get());
                writer.println("   WEAK BUY сигналов:     " + weakBuySignals.get());
                writer.println("   WEAK SELL сигналов:    " + weakSellSignals.get());
                writer.println("   Стоп-лосс сработал:    " + stopLossExecuted.get());
                writer.println("   Всего сделок:          " + trades.size());
                long profitable = trades.stream().filter(t -> t.profit.compareTo(BigDecimal.ZERO) > 0).count();
                writer.println("   Win rate:              " + (trades.isEmpty() ? 0 : profitable * 100 / trades.size()) + "%");
                writer.println();
                writer.println("⚙️ ПАРАМЕТРЫ СТРАТЕГИИ:");
                writer.println("   ENABLE_STRONG_SIGNALS: " + ENABLE_STRONG_SIGNALS);
                writer.println("   ENABLE_WEAK_SIGNALS:   " + ENABLE_WEAK_SIGNALS);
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
        log.info("📈 СТРАТЕГИЯ ИШИМОКУ v2.0 - ИТОГИ");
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

    private static class IchimokuLevel {
        String date;

        // Дневные линии
        BigDecimal tenkan;
        BigDecimal kijun;
        BigDecimal senkouA;
        BigDecimal senkouB;
        BigDecimal close;
        String dailyCloudPosition;
        String dailyTKCross;

        // Недельные линии (глобальный фильтр)
        BigDecimal weeklyTenkan;
        BigDecimal weeklyKijun;
        BigDecimal weeklySenkouA;
        BigDecimal weeklySenkouB;
        String weeklyCloudPosition;
        String weeklyTKCross;
        String weeklyTrendFilter;

        // КОМБИНИРОВАННЫЙ СИГНАЛ (самый важный)
        String combinedSignal;
    }

    private static class Position {
        final String symbol;
        final String type;
        final BigDecimal entryPrice;
        final BigDecimal size;
        final LocalDateTime openTime;
        final BigDecimal tenkan;
        final BigDecimal weeklyTenkan;

        Position(String symbol, String type, BigDecimal entryPrice, BigDecimal size,
                 LocalDateTime openTime, BigDecimal tenkan, BigDecimal weeklyTenkan) {
            this.symbol = symbol;
            this.type = type;
            this.entryPrice = entryPrice;
            this.size = size;
            this.openTime = openTime;
            this.tenkan = tenkan;
            this.weeklyTenkan = weeklyTenkan;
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
        BigDecimal tenkan;
        BigDecimal weeklyTenkan;
        String reason;
    }
}