// Файл: MEBilindjer.java
// Путь: com.example.quote_service.kafka.Bilindjer.MEBilindjer

package com.example.quote_service.kafka.Bilindjer;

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
 * MEBilindjer - Минутный исполнитель сигналов для стратегии Полос Боллинджера
 *
 * ВЕРСИЯ 3.0: С ПОДДЕРЖКОЙ lastPrices И КОРРЕКТНЫМ ЗАКРЫТИЕМ ПОЗИЦИЙ
 *
 * ЧТО ДЕЛАЕТ:
 * - Читает отсортированные минуты из топика "quotes_sorted"
 * - Загружает уровни Боллинджера из топика "LCBilindjer" (включая ATR)
 * - На каждой минуте проверяет сигналы и управляет позициями
 * - Хранит последние цены для корректного закрытия при завершении
 * - При завершении конвертирует все позиции в капитал по последней цене
 *
 * КЛАССИЧЕСКАЯ СТРАТЕГИЯ БОЛЛИНДЖЕРА:
 * - Вход LONG: цена закрытия дня < lower_band, на следующее утро цена всё ещё ниже lower_band
 * - Вход SHORT: цена закрытия дня > upper_band, на следующее утро цена всё ещё выше upper_band
 * - Выход: при касании middle_band (возврат к средней)
 * - Стоп-лосс: ATR (Average True Range) от цены входа
 */
//@Component
public class MEBilindjer {

    private static final Logger log = LoggerFactory.getLogger(MEBilindjer.class);

    // ================================================
    // НАСТРОЙКИ СТРАТЕГИИ БОЛЛИНДЖЕРА (жёстко в коде)
    // ================================================

    // ПАРАМЕТРЫ ВХОДА
    private static final boolean ENTRY_ONLY_IF_OUTSIDE_BANDS = true;   // Классика: true - вход только если цена всё ещё за полосой на первой минуте дня
    // false - вход сразу при получении дневного сигнала (более агрессивно)

    // ПАРАМЕТРЫ ВЫХОДА
    private static final boolean EXIT_AT_MIDDLE_BAND = true;            // Классика: true - выход при касании средней линии (mean reversion)
    // false - выход при касании противоположной полосы (трендовый вариант)
    private static final int MAX_HOLDING_DAYS = 0;                      // 0 = без ограничения, ждём сколько нужно (классика)
    // >0 = максимальное количество дней удержания позиции

    // УПРАВЛЕНИЕ КАПИТАЛОМ (классические значения)
    private static final BigDecimal INITIAL_CAPITAL = new BigDecimal("1000000");      // 1 млн руб. начальный капитал
    private static final BigDecimal POSITION_SIZE_PERCENT = new BigDecimal("0.50");   // 50% капитала на одну сделку (классический риск)

    // СТОП-ЛОСС НА ОСНОВЕ ATR
    private static final double STOP_LOSS_ATR_MULTIPLIER = 1.5;          // Стоп-лосс = ATR * 1.5 (классический множитель ATR)
    // ATR берётся из LCBilindjer (рассчитан на дневных данных)

    // КОМИССИИ И ПРОСКАЛЬЗЫВАНИЕ (опционально, для более точной симуляции)
    private static final BigDecimal COMMISSION_PERCENT = new BigDecimal("0.0004");   // 0.04% комиссия биржи
    private static final boolean APPLY_COMMISSION = false;              // Включить/выключить учёт комиссий
    private static final boolean APPLY_SLIPPAGE = false;                // Включить/выключить учёт проскальзывания
    private static final BigDecimal SLIPPAGE_PERCENT = new BigDecimal("0.0005");    // 0.05% проскальзывание

    // ================================================
    // KAFKA КОНФИГУРАЦИЯ
    // ================================================

    private static final String QUOTES_SORTED_TOPIC = "quotes_sorted";
    private static final String LEVELS_TOPIC = "LCBilindjer";

    private static final String REPORT_FILE = "logs/bilindjer_report.txt";
    private static final String TRADES_LOG_FILE = "logs/bilindjer_trades.txt";

    @Value("${spring.kafka.bootstrap-servers:localhost:9092}")
    private String bootstrapServers;

    private final ObjectMapper objectMapper = new ObjectMapper()
            .registerModule(new JavaTimeModule())
            .disable(SerializationFeature.WRITE_DATES_AS_TIMESTAMPS);

    // Хранилище уровней Боллинджера: Map<symbol, Map<date, BollingerLevel>>
    private final Map<String, Map<String, BollingerLevel>> levelsStore = new ConcurrentHashMap<>();

    // Хранилище последних цен для каждого символа (для корректного закрытия при завершении)
    private final Map<String, BigDecimal> lastPrices = new ConcurrentHashMap<>();

    // Торговая статистика
    private BigDecimal currentCapital = INITIAL_CAPITAL;
    private BigDecimal maxCapital = INITIAL_CAPITAL;
    private BigDecimal minCapital = INITIAL_CAPITAL;
    private BigDecimal totalCommissionPaid = BigDecimal.ZERO;
    private BigDecimal totalSlippagePaid = BigDecimal.ZERO;

    private final List<Trade> trades = new ArrayList<>();
    private final Map<String, Position> openPositions = new ConcurrentHashMap<>();

    private final AtomicLong minutesProcessed = new AtomicLong(0);
    private final AtomicLong signalsExecuted = new AtomicLong(0);
    private final AtomicLong stopLossExecuted = new AtomicLong(0);
    private final AtomicLong timeoutClosed = new AtomicLong(0);
    private final AtomicLong minutesSkippedNoLevels = new AtomicLong(0);

    private LocalDateTime startTime;
    private LocalDateTime endTime;
    private LocalDateTime lastProcessedMinute;
    private boolean isBankrupt = false;
    private String bankruptcyDate = "";

    @PostConstruct
    public void init() {
        startTime = LocalDateTime.now();
        log.info("📈 ========== ME: ПОЛОСЫ БОЛЛИНДЖЕРА v3.0 (с lastPrices) ==========");
        log.info("📅 Started at: {}", startTime.format(DateTimeFormatter.ofPattern("yyyy-MM-dd HH:mm:ss.SSS")));
        log.info("📋 Quotes topic (sorted): {}", QUOTES_SORTED_TOPIC);
        log.info("📋 Levels topic: {}", LEVELS_TOPIC);
        log.info("");
        log.info("⚙️ ПАРАМЕТРЫ ВХОДА:");
        log.info("   ENTRY_ONLY_IF_OUTSIDE_BANDS = {} (классика: true)", ENTRY_ONLY_IF_OUTSIDE_BANDS);
        log.info("");
        log.info("⚙️ ПАРАМЕТРЫ ВЫХОДА:");
        log.info("   EXIT_AT_MIDDLE_BAND = {} (классика: true)", EXIT_AT_MIDDLE_BAND);
        log.info("   MAX_HOLDING_DAYS = {} (классика: 0)", MAX_HOLDING_DAYS);
        log.info("");
        log.info("💰 УПРАВЛЕНИЕ КАПИТАЛОМ:");
        log.info("   Начальный капитал: {}", INITIAL_CAPITAL);
        log.info("   Размер позиции: {}% капитала", POSITION_SIZE_PERCENT.multiply(new BigDecimal("100")));
        log.info("   Стоп-лосс: {} x ATR", STOP_LOSS_ATR_MULTIPLIER);
        log.info("   Комиссии: {}% ({})", COMMISSION_PERCENT.multiply(new BigDecimal("100")), APPLY_COMMISSION ? "вкл" : "выкл");
        log.info("   Проскальзывание: {}% ({})", SLIPPAGE_PERCENT.multiply(new BigDecimal("100")), APPLY_SLIPPAGE ? "вкл" : "выкл");
        log.info("");
        log.info("🔄 Режим: потоковое чтение из отсортированного топика");
        log.info("⚠️  Требуется предварительный запуск LCBilindjer для расчёта уровней!");
        log.info("⚠️  При завершении все позиции закрываются по последней известной цене (lastPrices)");

        initTradesLogFile();
        runSimulation();
    }

    private void initTradesLogFile() {
        try {
            new File("logs").mkdirs();
            try (PrintWriter writer = new PrintWriter(new FileWriter(TRADES_LOG_FILE, false))) {
                String separator = "=".repeat(160);
                writer.println(separator);
                writer.println("📊 ЖУРНАЛ СДЕЛОК - СТРАТЕГИЯ ПОЛОС БОЛЛИНДЖЕРА v3.0");
                writer.println("📅 Создан: " + LocalDateTime.now().format(DateTimeFormatter.ofPattern("yyyy-MM-dd HH:mm:ss")));
                writer.println("⚙️ Параметры: ENTRY_OUTSIDE=" + ENTRY_ONLY_IF_OUTSIDE_BANDS +
                        ", EXIT_MIDDLE=" + EXIT_AT_MIDDLE_BAND +
                        ", HOLDING_DAYS=" + MAX_HOLDING_DAYS +
                        ", STOP_ATR=" + STOP_LOSS_ATR_MULTIPLIER +
                        ", COMMISSION=" + COMMISSION_PERCENT.multiply(new BigDecimal("100")) + "%");
                writer.println(separator);
                writer.println();
                writer.printf("%-4s | %-12s | %-6s | %-12s | %-19s | %-19s | %-10s | %-10s | %-12s | %-10s | %-10s | %s%n",
                        "№", "СИМВОЛ", "ТИП", "СИГНАЛ", "ВРЕМЯ ВХОДА", "ВРЕМЯ ВЫХОДА",
                        "ЦЕНА ВХ", "ЦЕНА ВЫХ", "ПРИБЫЛЬ", "ATR", "ДНЕЙ", "ДАТА");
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
            log.info("📥 Шаг 1/2: Загрузка уровней Боллинджера из топика {}...", LEVELS_TOPIC);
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
        props.put(ConsumerConfig.GROUP_ID_CONFIG, "bilindjer-loader-" + System.currentTimeMillis());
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

                            BollingerLevel level = new BollingerLevel();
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
                log.warn("   ⚠️ Убедитесь, что LCBilindjer запущен и обработал дневные свечи");
            } else {
                log.info("   ✅ Загружено {} уровней", String.format("%,d", levelsLoaded));
            }
        }
    }

    private void processMinutesFromSortedTopic() {
        Properties props = new Properties();
        props.put(ConsumerConfig.BOOTSTRAP_SERVERS_CONFIG, bootstrapServers);
        props.put(ConsumerConfig.GROUP_ID_CONFIG, "me-bilindjer-" + System.currentTimeMillis());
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
            log.info("✅ Обработка завершена. Всего минут: {}, время: {} сек, сделок: {}",
                    String.format("%,d", minutesProcessed.get()),
                    totalTime / 1000,
                    trades.size());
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

            // Сохраняем последнюю цену для символа (для корректного закрытия при shutdown)
            lastPrices.put(symbol, currentPrice);

            Map<String, BollingerLevel> symbolLevels = levelsStore.get(symbol);
            if (symbolLevels == null || symbolLevels.isEmpty()) {
                minutesSkippedNoLevels.incrementAndGet();
                return;
            }

            BollingerLevel todayLevel = symbolLevels.get(currentDateStr);
            if (todayLevel == null) {
                minutesSkippedNoLevels.incrementAndGet();
                return;
            }

            LocalDate yesterdayDate = candleTime.toLocalDate().minusDays(1);
            BollingerLevel yesterdayLevel = symbolLevels.get(yesterdayDate.toString());

            Position position = openPositions.get(symbol);

            // Стоп-лосс на основе ATR (проверяем на каждой минуте)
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

            // Вход в новую позицию (только если нет открытой позиции по этому символу)
            if (position == null) {
                if (yesterdayLevel != null && isLongSignal(yesterdayLevel, candleTime, currentPrice)) {
                    BigDecimal positionSize = getPositionSize();
                    if (currentCapital.compareTo(positionSize) >= 0) {
                        executeLong(symbol, currentPrice, candleTime, positionSize);
                        return;
                    }
                }

                if (yesterdayLevel != null && isShortSignal(yesterdayLevel, candleTime, currentPrice)) {
                    BigDecimal positionSize = getPositionSize();
                    if (currentCapital.compareTo(positionSize) >= 0) {
                        executeShort(symbol, currentPrice, candleTime, positionSize);
                        return;
                    }
                }
            }

            // Выход из позиции
            if (position != null) {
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

    private boolean isLongSignal(BollingerLevel yesterdayLevel, LocalDateTime candleTime, BigDecimal currentPrice) {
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

    private boolean isShortSignal(BollingerLevel yesterdayLevel, LocalDateTime candleTime, BigDecimal currentPrice) {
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

    private boolean isLongExitCondition(BollingerLevel todayLevel, BigDecimal currentPrice) {
        if (todayLevel == null) return false;

        if (EXIT_AT_MIDDLE_BAND) {
            return currentPrice.compareTo(todayLevel.middleBand) >= 0;
        } else {
            return currentPrice.compareTo(todayLevel.upperBand) >= 0;
        }
    }

    private boolean isShortExitCondition(BollingerLevel todayLevel, BigDecimal currentPrice) {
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

    private BigDecimal applyCommission(BigDecimal amount, String operation) {
        if (!APPLY_COMMISSION) return amount;
        BigDecimal commission = amount.multiply(COMMISSION_PERCENT);
        totalCommissionPaid = totalCommissionPaid.add(commission);
        log.debug("   💸 Комиссия {}: {} ({})", operation, commission.setScale(2, RoundingMode.HALF_UP), COMMISSION_PERCENT);
        return amount.subtract(commission);
    }

    private BigDecimal applySlippage(BigDecimal price, boolean isBuy) {
        if (!APPLY_SLIPPAGE) return price;
        BigDecimal slippageAmount = price.multiply(SLIPPAGE_PERCENT);
        totalSlippagePaid = totalSlippagePaid.add(slippageAmount);
        if (isBuy) {
            // При покупке проскальзывание увеличивает цену
            return price.add(slippageAmount);
        } else {
            // При продаже проскальзывание уменьшает цену
            return price.subtract(slippageAmount);
        }
    }

    private boolean checkStopLoss(Position position, BigDecimal currentPrice, LocalDateTime time, BollingerLevel todayLevel) {
        if (todayLevel == null || todayLevel.atr == null || todayLevel.atr.compareTo(BigDecimal.ZERO) == 0) {
            return false;
        }

        BigDecimal stopDistance = todayLevel.atr.multiply(BigDecimal.valueOf(STOP_LOSS_ATR_MULTIPLIER));
        BigDecimal stopPrice;

        if (position.type.equals("LONG")) {
            stopPrice = position.entryPrice.subtract(stopDistance);
            if (currentPrice.compareTo(stopPrice) <= 0) {
                BigDecimal exitPrice = applySlippage(currentPrice, false);
                BigDecimal lossAmount = position.size.multiply(
                        position.entryPrice.subtract(exitPrice).divide(position.entryPrice, 4, RoundingMode.HALF_UP)
                );
                currentCapital = currentCapital.add(position.size).add(lossAmount);
                currentCapital = applyCommission(currentCapital, "стоп-лосс");

                recordTrade(position.symbol, "LONG", position.entryPrice, exitPrice, lossAmount,
                        time.toLocalDate().toString(), position.size, position.openTime, time, todayLevel.atr, "STOP_LOSS");

                log.warn("🛑 СТОП-ЛОСС (ATR={}) LONG {}: ВХОД={} в {}, ВЫХОД={} в {}, УБЫТОК={}, КАПИТАЛ={}",
                        todayLevel.atr.setScale(2, RoundingMode.HALF_UP), position.symbol, position.entryPrice,
                        formatTime(position.openTime), exitPrice, formatTime(time),
                        lossAmount.setScale(2, RoundingMode.HALF_UP),
                        currentCapital.setScale(2, RoundingMode.HALF_UP));

                openPositions.remove(position.symbol);
                updateCapitalStats();
                stopLossExecuted.incrementAndGet();
                return true;
            }
        } else if (position.type.equals("SHORT")) {
            stopPrice = position.entryPrice.add(stopDistance);
            if (currentPrice.compareTo(stopPrice) >= 0) {
                BigDecimal exitPrice = applySlippage(currentPrice, false);
                BigDecimal lossAmount = position.size.multiply(
                        exitPrice.subtract(position.entryPrice).divide(position.entryPrice, 4, RoundingMode.HALF_UP)
                );
                currentCapital = currentCapital.add(position.size).add(lossAmount);
                currentCapital = applyCommission(currentCapital, "стоп-лосс");

                recordTrade(position.symbol, "SHORT", position.entryPrice, exitPrice, lossAmount,
                        time.toLocalDate().toString(), position.size, position.openTime, time, todayLevel.atr, "STOP_LOSS");

                log.warn("🛑 СТОП-ЛОСС (ATR={}) SHORT {}: ВХОД={} в {}, ВЫХОД={} в {}, УБЫТОК={}, КАПИТАЛ={}",
                        todayLevel.atr.setScale(2, RoundingMode.HALF_UP), position.symbol, position.entryPrice,
                        formatTime(position.openTime), exitPrice, formatTime(time),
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
        BigDecimal exitPrice = applySlippage(currentPrice, false);
        BigDecimal profit;

        if (position.type.equals("LONG")) {
            BigDecimal profitPercent = exitPrice.subtract(position.entryPrice).divide(position.entryPrice, 4, RoundingMode.HALF_UP);
            profit = position.size.multiply(profitPercent);
            currentCapital = currentCapital.add(position.size).add(profit);
        } else {
            BigDecimal profitPercent = position.entryPrice.subtract(exitPrice).divide(position.entryPrice, 4, RoundingMode.HALF_UP);
            profit = position.size.multiply(profitPercent);
            currentCapital = currentCapital.add(position.size).add(profit);
        }
        currentCapital = applyCommission(currentCapital, "таймаут");

        recordTrade(position.symbol, position.type, position.entryPrice, exitPrice, profit,
                time.toLocalDate().toString(), position.size, position.openTime, time, null, "TIMEOUT");

        log.info("⏰ ТАЙМАУТ ({} дней) {} {}: ВХОД={}, ВЫХОД={}, ПРИБЫЛЬ={}, КАПИТАЛ={}",
                MAX_HOLDING_DAYS, position.symbol, position.type,
                position.entryPrice, exitPrice, profit.setScale(2, RoundingMode.HALF_UP),
                currentCapital.setScale(2, RoundingMode.HALF_UP));

        openPositions.remove(position.symbol);
        updateCapitalStats();
        timeoutClosed.incrementAndGet();
    }

    private void executeLong(String symbol, BigDecimal price, LocalDateTime time, BigDecimal size) {
        BigDecimal entryPrice = applySlippage(price, true);
        openPositions.put(symbol, new Position(symbol, "LONG", entryPrice, size, time));
        currentCapital = currentCapital.subtract(size);
        currentCapital = applyCommission(currentCapital, "вход LONG");
        updateCapitalStats();
        signalsExecuted.incrementAndGet();

        log.info("🔵 ВХОД LONG {}: ЦЕНА={}, РАЗМЕР={}, КАПИТАЛ={}, ВРЕМЯ={}",
                symbol, entryPrice, size, currentCapital.setScale(2, RoundingMode.HALF_UP), formatTime(time));
    }

    private void executeShort(String symbol, BigDecimal price, LocalDateTime time, BigDecimal size) {
        BigDecimal entryPrice = applySlippage(price, true);
        openPositions.put(symbol, new Position(symbol, "SHORT", entryPrice, size, time));
        currentCapital = currentCapital.subtract(size);
        currentCapital = applyCommission(currentCapital, "вход SHORT");
        updateCapitalStats();
        signalsExecuted.incrementAndGet();

        log.info("🔴 ВХОД SHORT {}: ЦЕНА={}, РАЗМЕР={}, КАПИТАЛ={}, ВРЕМЯ={}",
                symbol, entryPrice, size, currentCapital.setScale(2, RoundingMode.HALF_UP), formatTime(time));
    }

    private void closeLong(Position position, BigDecimal price, LocalDateTime time) {
        BigDecimal exitPrice = applySlippage(price, false);
        BigDecimal profitPercent = exitPrice.subtract(position.entryPrice).divide(position.entryPrice, 4, RoundingMode.HALF_UP);
        BigDecimal profitAmount = position.size.multiply(profitPercent);
        currentCapital = currentCapital.add(position.size).add(profitAmount);
        currentCapital = applyCommission(currentCapital, "выход LONG");

        recordTrade(position.symbol, "LONG", position.entryPrice, exitPrice, profitAmount,
                time.toLocalDate().toString(), position.size, position.openTime, time, null, "EXIT_MIDDLE");

        openPositions.remove(position.symbol);
        updateCapitalStats();

        log.info("🟢 ВЫХОД LONG {}: ВХОД={} в {}, ВЫХОД={} в {}, ПРИБЫЛЬ={}, КАПИТАЛ={}",
                position.symbol, position.entryPrice,
                formatTime(position.openTime), exitPrice, formatTime(time),
                profitAmount.setScale(2, RoundingMode.HALF_UP),
                currentCapital.setScale(2, RoundingMode.HALF_UP));
    }

    private void closeShort(Position position, BigDecimal price, LocalDateTime time) {
        BigDecimal exitPrice = applySlippage(price, false);
        BigDecimal profitPercent = position.entryPrice.subtract(exitPrice).divide(position.entryPrice, 4, RoundingMode.HALF_UP);
        BigDecimal profitAmount = position.size.multiply(profitPercent);
        currentCapital = currentCapital.add(position.size).add(profitAmount);
        currentCapital = applyCommission(currentCapital, "выход SHORT");

        recordTrade(position.symbol, "SHORT", position.entryPrice, exitPrice, profitAmount,
                time.toLocalDate().toString(), position.size, position.openTime, time, null, "EXIT_MIDDLE");

        openPositions.remove(position.symbol);
        updateCapitalStats();

        log.info("🟣 ВЫХОД SHORT {}: ВХОД={} в {}, ВЫХОД={} в {}, ПРИБЫЛЬ={}, КАПИТАЛ={}",
                position.symbol, position.entryPrice,
                formatTime(position.openTime), exitPrice, formatTime(time),
                profitAmount.setScale(2, RoundingMode.HALF_UP),
                currentCapital.setScale(2, RoundingMode.HALF_UP));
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

            writer.printf("%-4d | %-12s | %-6s | %-12s | %-19s | %-19s | %-10.2f | %-10.2f | %+12.2f | %-10s | %-10d | %s%n",
                    trade.id, trade.symbol, trade.type, trade.reason, buyTimeStr, sellTimeStr,
                    trade.entryPrice, trade.exitPrice, trade.profit, atrStr, trade.daysHeld, trade.date);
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
     *
     * Логика закрытия:
     * 1. Если есть последняя цена из минутных данных → используем её
     * 2. Если нет (символ не встречался в минутах) → используем цену входа (безубыток)
     * 3. В лог выводится информация о том, какой тип цены использовался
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

            // Получаем последнюю известную цену для символа
            BigDecimal finalPrice = getLastPriceForSymbol(position.symbol);
            String priceSource;

            if (finalPrice != null) {
                priceSource = "последняя цена минуты";
                closedWithLastPrice++;
            } else {
                // Если цену не нашли, используем цену входа (безубыток)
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
            } else { // SHORT
                profit = position.size.multiply(
                        position.entryPrice.subtract(finalPrice).divide(position.entryPrice, 4, RoundingMode.HALF_UP)
                );
            }

            // Применяем комиссию при принудительном закрытии
            BigDecimal capitalBefore = currentCapital;
            currentCapital = currentCapital.add(position.size).add(profit);
            if (APPLY_COMMISSION) {
                BigDecimal commission = currentCapital.multiply(COMMISSION_PERCENT);
                totalCommissionPaid = totalCommissionPaid.add(commission);
                currentCapital = currentCapital.subtract(commission);
            }

            recordTrade(position.symbol, position.type, position.entryPrice, finalPrice, profit,
                    now.toLocalDate().toString(), position.size, position.openTime, now, null,
                    "FORCED_CLOSE (" + priceSource + ")");

            log.info("   💰 Конвертация {} {}: вход={}, финал={} ({}), прибыль={}, капитал={}",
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
        log.info("🛑 Завершение работы MEBilindjer v3.0...");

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
                writer.println("📈 СТРАТЕГИЯ ПОЛОС БОЛЛИНДЖЕРА v3.0 - ОТЧЁТ");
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
                if (APPLY_COMMISSION) {
                    writer.println("   Комиссии:              " + totalCommissionPaid.setScale(2, RoundingMode.HALF_UP));
                }
                if (APPLY_SLIPPAGE) {
                    writer.println("   Проскальзывание:       " + totalSlippagePaid.setScale(2, RoundingMode.HALF_UP));
                }
                writer.println();
                writer.println("📊 СТАТИСТИКА:");
                writer.println("   Обработано минут:      " + String.format("%,d", minutesProcessed.get()));
                writer.println("   Выполнено сигналов:    " + String.format("%,d", signalsExecuted.get()));
                writer.println("   Стоп-лосс сработал:    " + stopLossExecuted.get());
                writer.println("   Закрыто по таймауту:   " + timeoutClosed.get());
                writer.println("   Пропущено (нет уровней): " + minutesSkippedNoLevels.get());
                writer.println("   Всего сделок:          " + trades.size());

                long profitable = trades.stream().filter(t -> t.profit.compareTo(BigDecimal.ZERO) > 0).count();
                long losing = trades.stream().filter(t -> t.profit.compareTo(BigDecimal.ZERO) < 0).count();
                writer.println("   Прибыльных сделок:     " + profitable);
                writer.println("   Убыточных сделок:      " + losing);
                writer.println("   Win rate:              " + (trades.isEmpty() ? 0 : profitable * 100 / trades.size()) + "%");
                writer.println();
                writer.println("⚙️ ПАРАМЕТРЫ СТРАТЕГИИ:");
                writer.println("   ENTRY_ONLY_IF_OUTSIDE_BANDS: " + ENTRY_ONLY_IF_OUTSIDE_BANDS + " (классика: true)");
                writer.println("   EXIT_AT_MIDDLE_BAND:         " + EXIT_AT_MIDDLE_BAND + " (классика: true)");
                writer.println("   MAX_HOLDING_DAYS:            " + MAX_HOLDING_DAYS + " (классика: 0)");
                writer.println("   POSITION_SIZE:               " + POSITION_SIZE_PERCENT.multiply(new BigDecimal("100")) + "%");
                writer.println("   STOP_LOSS_ATR_MULTIPLIER:     " + STOP_LOSS_ATR_MULTIPLIER + " x ATR");
                writer.println("   APPLY_COMMISSION:            " + APPLY_COMMISSION);
                writer.println("   APPLY_SLIPPAGE:              " + APPLY_SLIPPAGE);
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
        log.info("📈 СТРАТЕГИЯ ПОЛОС БОЛЛИНДЖЕРА v3.0 - ИТОГИ");
        log.info(separator);
        log.info("   Финальный капитал: {}", currentCapital.setScale(2, RoundingMode.HALF_UP));
        BigDecimal totalReturn = currentCapital.subtract(INITIAL_CAPITAL);
        BigDecimal percentReturn = totalReturn.multiply(new BigDecimal("100")).divide(INITIAL_CAPITAL, 2, RoundingMode.HALF_UP);
        log.info("   Общая прибыль: {} ({}%)", totalReturn.setScale(2, RoundingMode.HALF_UP), percentReturn);
        log.info("   Всего сделок: {}", trades.size());
        long profitable = trades.stream().filter(t -> t.profit.compareTo(BigDecimal.ZERO) > 0).count();
        log.info("   Win rate: {}%", (trades.isEmpty() ? 0 : profitable * 100 / trades.size()));
        log.info("   Стоп-лосс сработал: {} раз", stopLossExecuted.get());
        if (APPLY_COMMISSION) {
            log.info("   Комиссии: {}", totalCommissionPaid.setScale(2, RoundingMode.HALF_UP));
        }
        if (isBankrupt) log.info("   💀 БАНКРОТСТВО на дате: {}", bankruptcyDate);
        log.info(separator);
        log.info("💰 ДЕНЬГИ ВОЗВРАЩЕНЫ НА СЧЁТ: {}", currentCapital.setScale(2, RoundingMode.HALF_UP));
    }

    // ==================== ВНУТРЕННИЕ КЛАССЫ ====================

    private static class BollingerLevel {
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