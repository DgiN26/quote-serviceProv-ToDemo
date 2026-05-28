// Файл: MERSI.java
// Путь: com.example.quote_service.kafka.RSI.MERSI

package com.example.quote_service.kafka.RSI;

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
 * MERSI - Минутный исполнитель сигналов для стратегии RSI
 *
 * ВЕРСИЯ 3.0: С МИНУТНОЙ БУФЕРИЗАЦИЕЙ ДЛЯ СИНХРОННОСТИ
 *
 * ЧТО ДЕЛАЕТ:
 * - Читает отсортированные минуты из "quotes_stocks_sorted"
 * - Загружает уровни RSI из "LCRSI"
 * - БУФЕРИЗУЕТ все свечи за одну минуту перед обработкой
 * - Принимает торговые решения на основе сигналов (все символы минуты обрабатываются вместе)
 *
 * ПРИОРИТЕТ СИГНАЛОВ:
 * 1. Дивергенция → вход без фильтрации
 * 2. RSI < oversold + бычий тренд → LONG
 * 3. RSI > overbought + медвежий тренд → SHORT
 * 4. Пересечение центра 50 → вход с подтверждением
 *
 * СИНХРОННОСТЬ:
 * - Все символы одной минуты обрабатываются вместе
 * - Ни один символ не "убегает вперёд"
 */
//@Component
public class MERSIv3 {

    private static final Logger log = LoggerFactory.getLogger(MERSI.class);

    // ================================================
    // НАСТРОЙКИ СТРАТЕГИИ RSI
    // ================================================
    private static final boolean ENABLE_DIVERGENCE_SIGNALS = true;
    private static final boolean ENABLE_ZONE_SIGNALS = true;
    private static final boolean ENABLE_CENTER_CROSS = true;
    private static final boolean FILTER_BY_TREND = true;
    private static final boolean ENTRY_AT_FIRST_MINUTE = true;

    private static final BigDecimal INITIAL_CAPITAL = new BigDecimal("1000000");
    private static final BigDecimal POSITION_SIZE_PERCENT = new BigDecimal("0.05");
    private static final BigDecimal STOP_LOSS_PERCENT = new BigDecimal("0.05");
    private static final int MAX_HOLDING_DAYS = 0;

    // ================================================
    // KAFKA КОНФИГУРАЦИЯ
    // ================================================
    private static final String QUOTES_SORTED_TOPIC = "quotes_stocks_sorted";
    private static final String LEVELS_TOPIC = "LCRSI";
    private static final String REPORT_FILE = "logs/rsi_report.txt";
    private static final String TRADES_LOG_FILE = "logs/rsi_trades.txt";

    private static final DateTimeFormatter MINUTE_FORMATTER = DateTimeFormatter.ofPattern("yyyy-MM-dd HH:mm");

    @Value("${spring.kafka.bootstrap-servers:localhost:9092}")
    private String bootstrapServers;

    private final ObjectMapper objectMapper = new ObjectMapper()
            .registerModule(new JavaTimeModule())
            .disable(SerializationFeature.WRITE_DATES_AS_TIMESTAMPS);

    private final Map<String, Map<String, RSILevel>> levelsStore = new ConcurrentHashMap<>();

    private BigDecimal currentCapital = INITIAL_CAPITAL;
    private BigDecimal maxCapital = INITIAL_CAPITAL;
    private BigDecimal minCapital = INITIAL_CAPITAL;
    private BigDecimal frozenCapital = BigDecimal.ZERO;

    private final List<Trade> trades = new ArrayList<>();
    private final Map<String, Position> openPositions = new ConcurrentHashMap<>();

    // ========== БУФЕРИЗАЦИЯ МИНУТ ==========
    private final Map<String, List<MinuteCandle>> currentMinuteBuffer = new HashMap<>();
    private String currentMinute = null;
    private final AtomicLong minutesProcessed_total = new AtomicLong(0);
    private final AtomicLong minutesBuffered = new AtomicLong(0);

    private final AtomicLong divergenceSignals = new AtomicLong(0);
    private final AtomicLong zoneSignals = new AtomicLong(0);
    private final AtomicLong centerSignals = new AtomicLong(0);
    private final AtomicLong stopLossExecuted = new AtomicLong(0);
    private final AtomicLong minutesSkippedNoLevels = new AtomicLong(0);

    private LocalDateTime startTime, endTime, lastProcessedMinute;
    private boolean isBankrupt = false;
    private String bankruptcyDate = "";

    @PostConstruct
    public void init() {
        startTime = LocalDateTime.now();
        log.info("📈 ========== ME: СТРАТЕГИЯ RSI v3.0 (С БУФЕРИЗАЦИЕЙ МИНУТ) ==========");
        log.info("📅 Started at: {}", startTime.format(DateTimeFormatter.ofPattern("yyyy-MM-dd HH:mm:ss.SSS")));
        log.info("📋 Quotes topic: {}", QUOTES_SORTED_TOPIC);
        log.info("📋 Levels topic: {}", LEVELS_TOPIC);
        log.info("⚙️ Сигналы: DIVERGENCE={}, ZONE={}, CENTER={}, TREND_FILTER={}",
                ENABLE_DIVERGENCE_SIGNALS, ENABLE_ZONE_SIGNALS, ENABLE_CENTER_CROSS, FILTER_BY_TREND);
        log.info("💰 Капитал: {}, позиция: {}%, стоп: {}%",
                INITIAL_CAPITAL, POSITION_SIZE_PERCENT.multiply(BigDecimal.valueOf(100)), STOP_LOSS_PERCENT.multiply(BigDecimal.valueOf(100)));
        log.info("🔄 Режим: буферизация минут (все символы одной минуты обрабатываются вместе)");

        initTradesLogFile();
        runSimulation();
    }

    private void initTradesLogFile() {
        try {
            new File("logs").mkdirs();
            try (PrintWriter w = new PrintWriter(new FileWriter(TRADES_LOG_FILE, false))) {
                w.println("=".repeat(160));
                w.println("📊 ЖУРНАЛ СДЕЛОК - RSI СТРАТЕГИЯ v3.0 (СИНХРОННАЯ)");
                w.println("📅 Создан: " + LocalDateTime.now().format(DateTimeFormatter.ofPattern("yyyy-MM-dd HH:mm:ss")));
                w.println("=".repeat(160));
                w.printf("%-4s | %-12s | %-6s | %-14s | %-19s | %-19s | %-10s | %-10s | %-12s | %s%n",
                        "№", "СИМВОЛ", "ТИП", "СИГНАЛ", "ВХОД", "ВЫХОД", "ЦЕНА ВХ", "ЦЕНА ВЫХ", "ПРИБЫЛЬ", "ДАТА");
                w.flush();
            }
        } catch (Exception e) {
            log.error("Failed to create trades log: {}", e.getMessage());
        }
    }

    private void runSimulation() {
        loadLevels();
        processMinutesFromSortedTopic();
        shutdown();
    }

    private String formatTime(LocalDateTime t) {
        return t != null ? t.format(DateTimeFormatter.ofPattern("yyyy-MM-dd HH:mm:ss")) : "N/A";
    }

    private void loadLevels() {
        Properties props = new Properties();
        props.put(ConsumerConfig.BOOTSTRAP_SERVERS_CONFIG, bootstrapServers);
        props.put(ConsumerConfig.GROUP_ID_CONFIG, "rsi-loader-" + System.currentTimeMillis());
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
                        String sym = n.get("symbol").asText();
                        String date = n.get("date").asText();
                        RSILevel lv = new RSILevel();
                        lv.date = date;
                        lv.rsi = new BigDecimal(n.get("rsi").asText());
                        lv.zone = n.get("zone").asText();
                        lv.trend = n.get("trend").asText();
                        lv.divergence = n.get("divergence").asText();
                        lv.crossedAboveCenter = n.get("crossed_above_center").asBoolean();
                        lv.crossedBelowCenter = n.get("crossed_below_center").asBoolean();
                        lv.close = new BigDecimal(n.get("close").asText());
                        levelsStore.computeIfAbsent(sym, k -> new HashMap<>()).put(date, lv);
                        loaded++;
                    } catch (Exception ignored) {}
                }
            }
        }
        log.info("✅ Загружено {} уровней для {} символов", loaded, levelsStore.size());
    }

    /**
     * Потоковое чтение из Kafka с буферизацией по минуте
     */
    private void processMinutesFromSortedTopic() {
        Properties props = new Properties();
        props.put(ConsumerConfig.BOOTSTRAP_SERVERS_CONFIG, bootstrapServers);
        props.put(ConsumerConfig.GROUP_ID_CONFIG, "me-rsi-v3-" + System.currentTimeMillis());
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

                for (ConsumerRecord<String, String> r : records) {
                    bufferAndProcess(r.value());
                }

                long now = System.currentTimeMillis();
                if (now - lastLogTime > 5000) {
                    lastLogTime = now;
                    log.info("📊 Прогресс: обработано {} минут, {} свечей в буфере, капитал: {}",
                            String.format("%,d", minutesProcessed_total.get()),
                            currentMinuteBuffer.values().stream().mapToInt(List::size).sum(),
                            currentCapital.setScale(2, RoundingMode.HALF_UP));
                }
            }
        }

        long totalTime = System.currentTimeMillis() - startTs;
        log.info("✅ Обработано {} минут за {} сек",
                String.format("%,d", minutesProcessed_total.get()), totalTime / 1000);
    }

    /**
     * Буферизация свечей по минуте и обработка при смене минуты
     */
    private void bufferAndProcess(String json) {
        try {
            JsonNode c = objectMapper.readTree(json);
            String symbol = c.has("symbol") ? c.get("symbol").asText() : null;
            if (symbol == null) return;

            if (!c.has("close") || !c.has("begin")) return;
            BigDecimal price = new BigDecimal(c.get("close").asText());
            String begin = c.get("begin").asText();
            LocalDateTime time = LocalDateTime.parse(begin, DateTimeFormatter.ofPattern("yyyy-MM-dd HH:mm:ss"));
            String minuteKey = time.format(MINUTE_FORMATTER);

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
            MinuteCandle candle = new MinuteCandle();
            candle.symbol = symbol;
            candle.price = price;
            candle.time = time;
            candle.rawJson = json;
            currentMinuteBuffer.computeIfAbsent(symbol, k -> new ArrayList<>()).add(candle);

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

            Map<String, RSILevel> symLevels = levelsStore.get(symbol);
            if (symLevels == null) {
                minutesSkippedNoLevels.incrementAndGet();
                continue;
            }

            RSILevel yesterdayLevel = null;
            for (int offset = 1; offset <= 5; offset++) {
                LocalDate checkDate = time.toLocalDate().minusDays(offset);
                RSILevel lv = symLevels.get(checkDate.toString());
                if (lv != null) {
                    yesterdayLevel = lv;
                    break;
                }
            }
            if (yesterdayLevel == null) {
                minutesSkippedNoLevels.incrementAndGet();
                continue;
            }

            Position pos = openPositions.get(symbol);

            // Стоп-лосс / таймаут для открытой позиции
            if (pos != null) {
                if (checkStopLoss(pos, candle.price, time)) continue;
                if (MAX_HOLDING_DAYS > 0 && Duration.between(pos.openTime, time).toDays() >= MAX_HOLDING_DAYS) {
                    closeByTimeout(pos, candle.price, time);
                    continue;
                }
            }

            boolean isEntryTime = !ENTRY_AT_FIRST_MINUTE ||
                    (time.getHour() == 10 && time.getMinute() == 0);

            // Вход в позицию (только если нет открытой позиции)
            if (pos == null && isEntryTime) {
                BigDecimal posSize = getPositionSize();
                if (currentCapital.compareTo(posSize) >= 0) {

                    if (ENABLE_DIVERGENCE_SIGNALS && "BULLISH".equals(yesterdayLevel.divergence)) {
                        executeLong(symbol, candle.price, time, posSize, "DIVERGENCE_BULLISH");
                        divergenceSignals.incrementAndGet();
                        continue;
                    }
                    if (ENABLE_DIVERGENCE_SIGNALS && "BEARISH".equals(yesterdayLevel.divergence)) {
                        executeShort(symbol, candle.price, time, posSize, "DIVERGENCE_BEARISH");
                        divergenceSignals.incrementAndGet();
                        continue;
                    }

                    if (ENABLE_ZONE_SIGNALS) {
                        boolean bull = !FILTER_BY_TREND || "BULLISH".equals(yesterdayLevel.trend);
                        boolean bear = !FILTER_BY_TREND || "BEARISH".equals(yesterdayLevel.trend);
                        if ("OVERSOLD".equals(yesterdayLevel.zone) && bull) {
                            executeLong(symbol, candle.price, time, posSize, "ZONE_OVERSOLD");
                            zoneSignals.incrementAndGet();
                            continue;
                        }
                        if ("OVERBOUGHT".equals(yesterdayLevel.zone) && bear) {
                            executeShort(symbol, candle.price, time, posSize, "ZONE_OVERBOUGHT");
                            zoneSignals.incrementAndGet();
                            continue;
                        }
                    }

                    if (ENABLE_CENTER_CROSS) {
                        if (yesterdayLevel.crossedAboveCenter) {
                            executeLong(symbol, candle.price, time, posSize, "CENTER_CROSS_UP");
                            centerSignals.incrementAndGet();
                            continue;
                        }
                        if (yesterdayLevel.crossedBelowCenter) {
                            executeShort(symbol, candle.price, time, posSize, "CENTER_CROSS_DOWN");
                            centerSignals.incrementAndGet();
                            continue;
                        }
                    }
                }
            }

            // Выход из позиции
            if (pos != null) {
                RSILevel today = symLevels.get(time.toLocalDate().toString());
                if (today != null) {
                    if (pos.type.equals("LONG")) {
                        if (("OVERBOUGHT".equals(today.zone) && "BEARISH".equals(today.trend)) ||
                                "BEARISH".equals(today.divergence) || today.crossedBelowCenter) {
                            closeLong(pos, candle.price, time);
                        }
                    } else {
                        if (("OVERSOLD".equals(today.zone) && "BULLISH".equals(today.trend)) ||
                                "BULLISH".equals(today.divergence) || today.crossedAboveCenter) {
                            closeShort(pos, candle.price, time);
                        }
                    }
                }
            }
        }

        minutesBuffered.incrementAndGet();
        if (minutesBuffered.get() % 1000 == 0) {
            log.info("📊 Обработано минут: {}, сигналов: див={}, зон={}, центр={}, капитал={}",
                    String.format("%,d", minutesBuffered.get()),
                    divergenceSignals.get(), zoneSignals.get(), centerSignals.get(),
                    currentCapital.setScale(2, RoundingMode.HALF_UP));
        }
    }

    private BigDecimal getPositionSize() {
        return currentCapital.multiply(POSITION_SIZE_PERCENT).setScale(2, RoundingMode.HALF_UP);
    }

    private boolean checkStopLoss(Position pos, BigDecimal price, LocalDateTime time) {
        if (pos.type.equals("LONG")) {
            BigDecimal stopPrice = pos.entryPrice.multiply(BigDecimal.ONE.subtract(STOP_LOSS_PERCENT));
            if (price.compareTo(stopPrice) <= 0) {
                BigDecimal loss = pos.size.multiply(
                        pos.entryPrice.subtract(price).divide(pos.entryPrice, 4, RoundingMode.HALF_UP));
                currentCapital = currentCapital.add(pos.size).add(loss);
                recordTrade(pos.symbol, "LONG", pos.entryPrice, price, loss,
                        time.toLocalDate().toString(), pos.size, pos.openTime, time, "STOP_LOSS");
                openPositions.remove(pos.symbol);
                updateCapitalStats();
                stopLossExecuted.incrementAndGet();
                return true;
            }
        } else {
            BigDecimal stopPrice = pos.entryPrice.multiply(BigDecimal.ONE.add(STOP_LOSS_PERCENT));
            if (price.compareTo(stopPrice) >= 0) {
                BigDecimal loss = pos.size.multiply(
                        price.subtract(pos.entryPrice).divide(pos.entryPrice, 4, RoundingMode.HALF_UP));
                currentCapital = currentCapital.add(pos.size).add(loss);
                recordTrade(pos.symbol, "SHORT", pos.entryPrice, price, loss,
                        time.toLocalDate().toString(), pos.size, pos.openTime, time, "STOP_LOSS");
                openPositions.remove(pos.symbol);
                updateCapitalStats();
                stopLossExecuted.incrementAndGet();
                return true;
            }
        }
        return false;
    }

    private void closeByTimeout(Position pos, BigDecimal price, LocalDateTime time) {
        if (pos.type.equals("LONG")) {
            BigDecimal profit = pos.size.multiply(price.subtract(pos.entryPrice).divide(pos.entryPrice, 4, RoundingMode.HALF_UP));
            currentCapital = currentCapital.add(pos.size).add(profit);
            recordTrade(pos.symbol, "LONG", pos.entryPrice, price, profit,
                    time.toLocalDate().toString(), pos.size, pos.openTime, time, "TIMEOUT");
        } else {
            BigDecimal profit = pos.size.multiply(pos.entryPrice.subtract(price).divide(pos.entryPrice, 4, RoundingMode.HALF_UP));
            currentCapital = currentCapital.add(pos.size).add(profit);
            recordTrade(pos.symbol, "SHORT", pos.entryPrice, price, profit,
                    time.toLocalDate().toString(), pos.size, pos.openTime, time, "TIMEOUT");
        }
        openPositions.remove(pos.symbol);
        updateCapitalStats();
    }

    private void executeLong(String symbol, BigDecimal price, LocalDateTime time, BigDecimal size, String signal) {
        openPositions.put(symbol, new Position(symbol, "LONG", price, size, time));
        currentCapital = currentCapital.subtract(size);
        updateCapitalStats();
        log.info("🔵 LONG {} [{}]: цена={}, размер={}, капитал={}", symbol, signal, price, size,
                currentCapital.setScale(2, RoundingMode.HALF_UP));
    }

    private void executeShort(String symbol, BigDecimal price, LocalDateTime time, BigDecimal size, String signal) {
        openPositions.put(symbol, new Position(symbol, "SHORT", price, size, time));
        currentCapital = currentCapital.subtract(size);
        updateCapitalStats();
        log.info("🔴 SHORT {} [{}]: цена={}, размер={}, капитал={}", symbol, signal, price, size,
                currentCapital.setScale(2, RoundingMode.HALF_UP));
    }

    private void closeLong(Position pos, BigDecimal price, LocalDateTime time) {
        BigDecimal profit = pos.size.multiply(price.subtract(pos.entryPrice).divide(pos.entryPrice, 4, RoundingMode.HALF_UP));
        currentCapital = currentCapital.add(pos.size).add(profit);
        recordTrade(pos.symbol, "LONG", pos.entryPrice, price, profit,
                time.toLocalDate().toString(), pos.size, pos.openTime, time, "EXIT");
        openPositions.remove(pos.symbol);
        updateCapitalStats();
    }

    private void closeShort(Position pos, BigDecimal price, LocalDateTime time) {
        BigDecimal profit = pos.size.multiply(pos.entryPrice.subtract(price).divide(pos.entryPrice, 4, RoundingMode.HALF_UP));
        currentCapital = currentCapital.add(pos.size).add(profit);
        recordTrade(pos.symbol, "SHORT", pos.entryPrice, price, profit,
                time.toLocalDate().toString(), pos.size, pos.openTime, time, "EXIT");
        openPositions.remove(pos.symbol);
        updateCapitalStats();
    }

    private void recordTrade(String symbol, String type, BigDecimal entry, BigDecimal exit,
                             BigDecimal profit, String date, BigDecimal size,
                             LocalDateTime buy, LocalDateTime sell, String reason) {
        Trade t = new Trade();
        t.id = trades.size() + 1;
        t.symbol = symbol;
        t.type = type;
        t.entryPrice = entry;
        t.exitPrice = exit;
        t.profit = profit;
        t.date = date;
        t.size = size;
        t.buyTime = buy;
        t.sellTime = sell;
        t.reason = reason;
        trades.add(t);

        try (PrintWriter w = new PrintWriter(new FileWriter(TRADES_LOG_FILE, true))) {
            w.printf("%-4d | %-12s | %-6s | %-14s | %-19s | %-19s | %-10.2f | %-10.2f | %+12.2f | %s%n",
                    t.id, t.symbol, t.type, t.reason, formatTime(t.buyTime), formatTime(t.sellTime),
                    t.entryPrice, t.exitPrice, t.profit, t.date);
        } catch (Exception ignored) {}
    }

    private void updateCapitalStats() {
        if (currentCapital.compareTo(maxCapital) > 0) maxCapital = currentCapital;
        if (currentCapital.compareTo(minCapital) < 0) minCapital = currentCapital;
        if (currentCapital.compareTo(BigDecimal.ZERO) <= 0 && !isBankrupt) {
            isBankrupt = true;
            bankruptcyDate = lastProcessedMinute != null ? lastProcessedMinute.toLocalDate().toString() : "UNKNOWN";
            log.error("💀 БАНКРОТСТВО {}! Капитал = 0", bankruptcyDate);
        }
        frozenCapital = openPositions.values().stream()
                .map(p -> p.size)
                .reduce(BigDecimal.ZERO, BigDecimal::add);
    }

    public BigDecimal getFrozenCapital() {
        return frozenCapital;
    }

    private void closeAllPositions() {
        if (openPositions.isEmpty()) {
            log.info("🔒 Нет открытых позиций для закрытия");
            return;
        }

        log.info("🔒 Закрытие {} открытых позиций (возврат тела без убытка)...", openPositions.size());
        LocalDateTime now = LocalDateTime.now();
        BigDecimal totalReturned = BigDecimal.ZERO;

        for (Map.Entry<String, Position> entry : openPositions.entrySet()) {
            Position pos = entry.getValue();
            currentCapital = currentCapital.add(pos.size);
            totalReturned = totalReturned.add(pos.size);
            recordTrade(pos.symbol, pos.type, pos.entryPrice, pos.entryPrice, BigDecimal.ZERO,
                    now.toLocalDate().toString(), pos.size, pos.openTime, now, "FORCED_CLOSE");
        }

        openPositions.clear();
        updateCapitalStats();
        log.info("✅ Все позиции закрыты. Возвращено в капитал: {}, итоговый капитал: {}",
                totalReturned.setScale(2, RoundingMode.HALF_UP),
                currentCapital.setScale(2, RoundingMode.HALF_UP));
    }

    @PreDestroy
    public void shutdown() {
        log.info("🛑 Завершение работы MERSI v3.0...");

        if (!openPositions.isEmpty()) {
            BigDecimal frozenBeforeClose = openPositions.values().stream()
                    .map(p -> p.size)
                    .reduce(BigDecimal.ZERO, BigDecimal::add);
            log.info("💰 ДО ЗАКРЫТИЯ ПОЗИЦИЙ: свободный={}, заморожено={}, всего={}",
                    currentCapital.setScale(2, RoundingMode.HALF_UP),
                    frozenBeforeClose.setScale(2, RoundingMode.HALF_UP),
                    currentCapital.add(frozenBeforeClose).setScale(2, RoundingMode.HALF_UP));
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
            try (PrintWriter w = new PrintWriter(new FileWriter(REPORT_FILE, false))) {
                String sep = "=".repeat(80);
                w.println(sep);
                w.println("📈 СТРАТЕГИЯ RSI v3.0 - ОТЧЁТ (СИНХРОННАЯ)");
                w.println(sep);
                w.println("💰 Начальный капитал:     " + INITIAL_CAPITAL.setScale(2, RoundingMode.HALF_UP));
                w.println("💰 Финальный капитал:     " + currentCapital.setScale(2, RoundingMode.HALF_UP));
                BigDecimal total = currentCapital.subtract(INITIAL_CAPITAL);
                w.println("📈 Общая прибыль:         " + total.setScale(2, RoundingMode.HALF_UP) + " (" +
                        total.multiply(BigDecimal.valueOf(100)).divide(INITIAL_CAPITAL, 2, RoundingMode.HALF_UP) + "%)");
                w.println("💰 Заморожено в позициях: " + frozenCapital.setScale(2, RoundingMode.HALF_UP));
                w.println();
                w.println("📊 СТАТИСТИКА:");
                w.println("   Обработано минут:      " + String.format("%,d", minutesBuffered.get()));
                w.println("   Всего сделок:          " + trades.size());
                w.println("   Дивергенций:           " + divergenceSignals.get());
                w.println("   Зон:                   " + zoneSignals.get());
                w.println("   Центр:                 " + centerSignals.get());
                w.println("   Стоп-лосс:             " + stopLossExecuted.get());
                long profit = trades.stream().filter(t -> t.profit.compareTo(BigDecimal.ZERO) > 0).count();
                w.println("   Win rate:              " + (trades.isEmpty() ? 0 : profit * 100 / trades.size()) + "%");
                w.println(sep);
            }
        } catch (Exception e) {
            log.error("Failed to save report: {}", e.getMessage());
        }
    }

    private void printReport() {
        String sep = "=".repeat(80);
        log.info(sep);
        log.info("📈 СТРАТЕГИЯ RSI v3.0 - ИТОГИ");
        log.info(sep);
        log.info("   Финальный капитал: {}", currentCapital.setScale(2, RoundingMode.HALF_UP));
        log.info("   Всего сделок: {}", trades.size());
        log.info("   Дивергенций: {}, Зон: {}, Центр: {}", divergenceSignals.get(), zoneSignals.get(), centerSignals.get());
        long profit = trades.stream().filter(t -> t.profit.compareTo(BigDecimal.ZERO) > 0).count();
        log.info("   Win rate: {}%", (trades.isEmpty() ? 0 : profit * 100 / trades.size()));
        if (isBankrupt) log.info("   💀 БАНКРОТСТВО: {}", bankruptcyDate);
        log.info(sep);
    }

    // ==================== ВНУТРЕННИЕ КЛАССЫ ====================

    private static class MinuteCandle {
        String symbol;
        BigDecimal price;
        LocalDateTime time;
        String rawJson;
    }

    private static class RSILevel {
        String date;
        BigDecimal rsi;
        String zone;
        String trend;
        String divergence;
        boolean crossedAboveCenter;
        boolean crossedBelowCenter;
        BigDecimal close;
    }

    private static class Position {
        final String symbol;
        final String type;
        final BigDecimal entryPrice;
        final BigDecimal size;
        final LocalDateTime openTime;
        Position(String s, String t, BigDecimal p, BigDecimal sz, LocalDateTime ot) {
            symbol = s; type = t; entryPrice = p; size = sz; openTime = ot;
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
        String reason;
    }
}