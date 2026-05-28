package com.example.Stochastic.logick;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.databind.SerializationFeature;
import com.fasterxml.jackson.datatype.jsr310.JavaTimeModule;
import org.apache.kafka.clients.consumer.ConsumerConfig;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.clients.consumer.ConsumerRecords;
import org.apache.kafka.clients.consumer.KafkaConsumer;
import org.apache.kafka.common.serialization.StringDeserializer;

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
 * MEStochasticv3 — Минутный исполнитель для стратегии Стохастика.
 *
 * ЧИТАЕТ ЧЕТЫРЕ ТОПИКА:
 *   {userId}_sm          — отсортированные минуты
 *   {userId}_trend       — недельный тренд
 *   {userId}_oscelytor   — осциллятор
 *   {userId}_divergence  — дивергенции
 *
 * ПРИОРИТЕТ СИГНАЛОВ (задаётся пользователем):
 *   first → second → third (например: divergence → oscelytor → trend)
 *
 * ВСЕ ПАРАМЕТРЫ ЗАДАЮТСЯ ЧЕРЕЗ JSON.
 */
public class MEStochasticv3 {

    private final ObjectMapper objectMapper = new ObjectMapper()
            .registerModule(new JavaTimeModule())
            .disable(SerializationFeature.WRITE_DATES_AS_TIMESTAMPS);

    private static final DateTimeFormatter MINUTE_FORMATTER =
            DateTimeFormatter.ofPattern("yyyy-MM-dd HH:mm");
    private static final DateTimeFormatter DATE_FORMATTER =
            DateTimeFormatter.ofPattern("yyyy-MM-dd HH:mm:ss");

    // Конфигурация (задаётся через setter'ы)
    private String bootstrapServers;
    private String quotesTopic;
    private String trendTopic;
    private String oscelytorTopic;
    private String divergenceTopic;
    private String resultsTopic;
    private String userId;

    // Параметры из JSON
    private Map<String, Object> signalPriority;
    private Map<String, Object> trendFilter;
    private Map<String, Object> entryConfig;
    private Map<String, Object> moneyManagement;

    // Управление капиталом (из JSON)
    private BigDecimal initialCapital;
    private BigDecimal currentCapital;
    private BigDecimal maxCapital;
    private BigDecimal minCapital;
    private BigDecimal positionSizePercent;
    private BigDecimal stopLossPercent;
    private int maxHoldingDays;

    // Вход
    private boolean entryAtFirstMinute;
    private int entryHour;
    private int entryMinute;

    // Тренд-фильтр
    private boolean trendFilterEnabled;
    private String bullishRule;
    private String bearishRule;
    private String neutralRule;

    // Хранилища сигналов
    private final Map<String, Map<String, String>> trendStore = new ConcurrentHashMap<>();
    private final Map<String, Map<String, OscelytorSignal>> oscelytorStore = new ConcurrentHashMap<>();
    private final Map<String, Map<String, String>> divergenceStore = new ConcurrentHashMap<>();

    // Торговля
    private final List<Trade> trades = new ArrayList<>();
    private final Map<String, Position> openPositions = new ConcurrentHashMap<>();

    // Буферизация минут
    private final Map<String, List<MinuteCandle>> currentMinuteBuffer = new HashMap<>();
    private String currentMinute = null;

    // Статистика
    private final AtomicLong minutesProcessed = new AtomicLong(0);
    private final AtomicLong divergenceSignals = new AtomicLong(0);
    private final AtomicLong crossoverSignals = new AtomicLong(0);
    private final AtomicLong stopLossExecuted = new AtomicLong(0);
    private final AtomicLong minutesSkippedNoLevels = new AtomicLong(0);

    // Хранилище последних цен
    private final Map<String, BigDecimal> lastPrices = new ConcurrentHashMap<>();

    private LocalDateTime startTime;
    private LocalDateTime endTime;
    private LocalDateTime lastProcessedMinute;
    private boolean isBankrupt = false;
    private String bankruptcyDate = "";

    private String tradesLogFile;
    private String reportFile;

    // ===================== SETTERS =====================
    public void setBootstrapServers(String bootstrapServers) { this.bootstrapServers = bootstrapServers; }
    public void setQuotesTopic(String quotesTopic) { this.quotesTopic = quotesTopic; }
    public void setTrendTopic(String trendTopic) { this.trendTopic = trendTopic; }
    public void setOscelytorTopic(String oscelytorTopic) { this.oscelytorTopic = oscelytorTopic; }
    public void setDivergenceTopic(String divergenceTopic) { this.divergenceTopic = divergenceTopic; }
    public void setResultsTopic(String resultsTopic) { this.resultsTopic = resultsTopic; }
    public void setUserId(String userId) { this.userId = userId; }

    public void setSignalPriority(Map<String, Object> signalPriority) { this.signalPriority = signalPriority; }
    public void setTrendFilter(Map<String, Object> trendFilter) { this.trendFilter = trendFilter; }
    public void setEntryConfig(Map<String, Object> entryConfig) { this.entryConfig = entryConfig; }
    public void setMoneyManagement(Map<String, Object> moneyManagement) { this.moneyManagement = moneyManagement; }

    /**
     * Запускает симуляцию.
     */
    public void simulate() {
        startTime = LocalDateTime.now();

        // Парсим параметры
        parseParameters();

        // Инициализируем файлы
        String logDir = "logs/" + userId;
        new File(logDir).mkdirs();
        tradesLogFile = logDir + "/stochastic_trades.txt";
        reportFile = logDir + "/stochastic_report.txt";

        System.out.println("📈 ========== ME: СТОХАСТИЧЕСКАЯ СТРАТЕГИЯ ==========");
        System.out.println("📋 Quotes:     " + quotesTopic);
        System.out.println("📋 Trend:      " + trendTopic);
        System.out.println("📋 Oscelytor:  " + oscelytorTopic);
        System.out.println("📋 Divergence: " + divergenceTopic);
        System.out.println("");
        System.out.println("⚙️ ПРИОРИТЕТ СИГНАЛОВ:");
        System.out.println("   1st: " + signalPriority.getOrDefault("first", "divergence"));
        System.out.println("   2nd: " + signalPriority.getOrDefault("second", "oscelytor"));
        System.out.println("   3rd: " + signalPriority.getOrDefault("third", "trend"));
        System.out.println("");
        System.out.println("💰 КАПИТАЛ:");
        System.out.println("   Начальный: " + initialCapital);
        System.out.println("   Позиция:   " + positionSizePercent + "%");
        System.out.println("   Стоп-лосс: " + stopLossPercent + "%");

        initTradesLogFile();

        // Шаг 1: Загружаем сигналы
        System.out.println("");
        System.out.println("📥 Загрузка сигналов...");
        loadTrendSignals();
        loadOscelytorSignals();
        loadDivergenceSignals();
        System.out.println("   ✅ Trend: " + trendStore.size() + " символов");
        System.out.println("   ✅ Oscelytor: " + oscelytorStore.size() + " символов");
        System.out.println("   ✅ Divergence: " + divergenceStore.size() + " символов");

        // Шаг 2: Симуляция по минутам
        System.out.println("");
        System.out.println("🚀 Запуск симуляции...");
        processMinutes();

        // Завершение
        closeAllPositions();
        endTime = LocalDateTime.now();
        saveReport();
        printReport();
    }

    /**
     * Парсит все параметры из JSON-конфигов.
     */
    private void parseParameters() {
        // Money management
        initialCapital = getBigDecimalParam(moneyManagement, "initial_capital", new BigDecimal("1000000"));
        currentCapital = initialCapital;
        maxCapital = initialCapital;
        minCapital = initialCapital;
        positionSizePercent = getBigDecimalParam(moneyManagement, "position_size_percent", new BigDecimal("5.0"))
                .divide(new BigDecimal("100"), 4, RoundingMode.HALF_UP);
        stopLossPercent = getBigDecimalParam(moneyManagement, "stop_loss_percent", new BigDecimal("5.0"))
                .divide(new BigDecimal("100"), 4, RoundingMode.HALF_UP);
        maxHoldingDays = getIntParam(moneyManagement, "max_holding_days", 0);

        // Entry
        entryAtFirstMinute = getBooleanParam(entryConfig, "entry_at_first_minute", true);
        entryHour = getIntParam(entryConfig, "entry_hour", 10);
        entryMinute = getIntParam(entryConfig, "entry_minute", 0);

        // Trend filter
        trendFilterEnabled = getBooleanParam(trendFilter, "enabled", true);
        bullishRule = getStringParam(trendFilter, "bullish", "LONG_ONLY");
        bearishRule = getStringParam(trendFilter, "bearish", "SHORT_ONLY");
        neutralRule = getStringParam(trendFilter, "neutral", "BOTH");
    }

    // ===================== ЗАГРУЗКА СИГНАЛОВ =====================

    private void loadTrendSignals() {
        Properties props = createConsumerProperties("me-trend-loader-" + System.currentTimeMillis());
        try (KafkaConsumer<String, String> consumer = new KafkaConsumer<>(props)) {
            consumer.subscribe(Collections.singletonList(trendTopic));

            int emptyPolls = 0;
            while (emptyPolls < 10) {
                ConsumerRecords<String, String> records = consumer.poll(Duration.ofSeconds(2));
                if (records.isEmpty()) { emptyPolls++; continue; }
                emptyPolls = 0;

                for (ConsumerRecord<String, String> record : records) {
                    try {
                        JsonNode json = objectMapper.readTree(record.value());
                        String symbol = json.get("symbol").asText();
                        String date = json.get("week_end_date").asText();
                        String trend = json.get("trend").asText();

                        trendStore.computeIfAbsent(symbol, k -> new HashMap<>()).put(date, trend);
                    } catch (Exception ignored) {}
                }
            }
        }
    }

    private void loadOscelytorSignals() {
        Properties props = createConsumerProperties("me-oscelytor-loader-" + System.currentTimeMillis());
        try (KafkaConsumer<String, String> consumer = new KafkaConsumer<>(props)) {
            consumer.subscribe(Collections.singletonList(oscelytorTopic));

            int emptyPolls = 0;
            while (emptyPolls < 10) {
                ConsumerRecords<String, String> records = consumer.poll(Duration.ofSeconds(2));
                if (records.isEmpty()) { emptyPolls++; continue; }
                emptyPolls = 0;

                for (ConsumerRecord<String, String> record : records) {
                    try {
                        JsonNode json = objectMapper.readTree(record.value());
                        String symbol = json.get("symbol").asText();
                        String date = json.get("date").asText();

                        OscelytorSignal signal = new OscelytorSignal();
                        signal.slowK = json.has("slow_k") ? new BigDecimal(json.get("slow_k").asText()) : BigDecimal.ZERO;
                        signal.slowD = json.has("slow_d") ? new BigDecimal(json.get("slow_d").asText()) : BigDecimal.ZERO;
                        signal.zone = json.has("zone") ? json.get("zone").asText() : "NEUTRAL";
                        signal.crossedAbove = json.has("crossed_above") && json.get("crossed_above").asBoolean();
                        signal.crossedBelow = json.has("crossed_below") && json.get("crossed_below").asBoolean();

                        oscelytorStore.computeIfAbsent(symbol, k -> new HashMap<>()).put(date, signal);
                    } catch (Exception ignored) {}
                }
            }
        }
    }

    private void loadDivergenceSignals() {
        Properties props = createConsumerProperties("me-divergence-loader-" + System.currentTimeMillis());
        try (KafkaConsumer<String, String> consumer = new KafkaConsumer<>(props)) {
            consumer.subscribe(Collections.singletonList(divergenceTopic));

            int emptyPolls = 0;
            while (emptyPolls < 10) {
                ConsumerRecords<String, String> records = consumer.poll(Duration.ofSeconds(2));
                if (records.isEmpty()) { emptyPolls++; continue; }
                emptyPolls = 0;

                for (ConsumerRecord<String, String> record : records) {
                    try {
                        JsonNode json = objectMapper.readTree(record.value());
                        String symbol = json.get("symbol").asText();
                        String date = json.get("date").asText();
                        String divergence = json.get("divergence").asText();

                        divergenceStore.computeIfAbsent(symbol, k -> new HashMap<>()).put(date, divergence);
                    } catch (Exception ignored) {}
                }
            }
        }
    }

    // ===================== СИМУЛЯЦИЯ =====================

    private void processMinutes() {
        Properties props = createConsumerProperties("me-simulator-" + System.currentTimeMillis());
        props.put(ConsumerConfig.FETCH_MAX_BYTES_CONFIG, "52428800");

        long startTs = System.currentTimeMillis();
        long lastLogTime = System.currentTimeMillis();

        try (KafkaConsumer<String, String> consumer = new KafkaConsumer<>(props)) {
            consumer.subscribe(Collections.singletonList(quotesTopic));

            while (true) {
                ConsumerRecords<String, String> records = consumer.poll(Duration.ofMillis(100));
                if (records.isEmpty()) {
                    // Обрабатываем остаток буфера
                    if (!currentMinuteBuffer.isEmpty()) {
                        processMinuteBuffer();
                    }
                    if (minutesProcessed.get() > 0) break;
                    continue;
                }

                for (ConsumerRecord<String, String> record : records) {
                    bufferMinute(record.value());
                }

                long now = System.currentTimeMillis();
                if (now - lastLogTime > 5000) {
                    lastLogTime = now;
                    System.out.println("📊 Минут: " + formatNumber(minutesProcessed.get())
                            + ", капитал: " + currentCapital.setScale(2, RoundingMode.HALF_UP)
                            + ", дивергенций: " + divergenceSignals.get()
                            + ", кроссоверов: " + crossoverSignals.get());
                }
            }

            long totalTime = System.currentTimeMillis() - startTs;
            System.out.println("✅ Обработано " + formatNumber(minutesProcessed.get())
                    + " минут за " + (totalTime / 1000) + " сек");
        }
    }

    private void bufferMinute(String json) {
        try {
            JsonNode candle = objectMapper.readTree(json);
            String symbol = candle.has("symbol") ? candle.get("symbol").asText() : null;
            if (symbol == null || !candle.has("close") || !candle.has("begin")) return;

            BigDecimal price = new BigDecimal(candle.get("close").asText());
            String beginStr = candle.get("begin").asText();
            LocalDateTime time = LocalDateTime.parse(beginStr, DATE_FORMATTER);
            String minuteKey = time.format(MINUTE_FORMATTER);

            lastPrices.put(symbol, price);

            if (currentMinute == null) {
                currentMinute = minuteKey;
            }

            if (!minuteKey.equals(currentMinute)) {
                processMinuteBuffer();
                currentMinuteBuffer.clear();
                currentMinute = minuteKey;
                minutesProcessed.incrementAndGet();
            }

            MinuteCandle mc = new MinuteCandle();
            mc.symbol = symbol;
            mc.price = price;
            mc.time = time;
            currentMinuteBuffer.computeIfAbsent(symbol, k -> new ArrayList<>()).add(mc);

        } catch (Exception ignored) {}
    }

    private void processMinuteBuffer() {
        if (currentMinuteBuffer.isEmpty()) return;

        for (Map.Entry<String, List<MinuteCandle>> entry : currentMinuteBuffer.entrySet()) {
            String symbol = entry.getKey();
            List<MinuteCandle> candles = entry.getValue();
            MinuteCandle candle = candles.get(candles.size() - 1);
            LocalDateTime time = candle.time;

            lastProcessedMinute = time;

            // Получаем вчерашние сигналы
            LocalDate yesterday = time.toLocalDate().minusDays(1);
            String yesterdayStr = findClosestDate(symbol, yesterday);

            String divergence = getDivergence(symbol, yesterdayStr);
            OscelytorSignal oscelytor = getOscelytor(symbol, yesterdayStr);
            String trend = getClosestTrend(symbol, time.toLocalDate());

            if (oscelytor == null) {
                minutesSkippedNoLevels.incrementAndGet();
                continue;
            }

            Position position = openPositions.get(symbol);

            // Стоп-лосс
            if (position != null && checkStopLoss(position, candle.price, time)) {
                continue;
            }

            // Таймаут
            if (position != null && maxHoldingDays > 0) {
                long daysHeld = Duration.between(position.openTime, time).toDays();
                if (daysHeld >= maxHoldingDays) {
                    closeByTimeout(position, candle.price, time);
                    continue;
                }
            }

            boolean isEntryTime = !entryAtFirstMinute
                    || (time.getHour() == entryHour && time.getMinute() == entryMinute);

            // Нет позиции — проверяем сигналы по приоритету
            if (position == null && isEntryTime) {
                BigDecimal positionSize = getPositionSize();
                if (currentCapital.compareTo(positionSize) < 0) continue;

                String first = getStringParam(signalPriority, "first", "divergence");
                String second = getStringParam(signalPriority, "second", "oscelytor");
                String third = getStringParam(signalPriority, "third", "trend");

                // Приоритет 1
                if ("divergence".equals(first)) {
                    if (checkDivergenceSignal(symbol, divergence, "BULLISH", candle.price, time, positionSize)) continue;
                    if (checkDivergenceSignal(symbol, divergence, "BEARISH", candle.price, time, positionSize)) continue;
                } else if ("oscelytor".equals(first)) {
                    if (checkOscelytorSignal(symbol, oscelytor, candle.price, time, positionSize)) continue;
                }

                // Приоритет 2
                if ("divergence".equals(second)) {
                    if (checkDivergenceSignal(symbol, divergence, "BULLISH", candle.price, time, positionSize)) continue;
                    if (checkDivergenceSignal(symbol, divergence, "BEARISH", candle.price, time, positionSize)) continue;
                } else if ("oscelytor".equals(second)) {
                    if (checkOscelytorSignal(symbol, oscelytor, candle.price, time, positionSize)) continue;
                }

                // Приоритет 3
                if ("divergence".equals(third)) {
                    if (checkDivergenceSignal(symbol, divergence, "BULLISH", candle.price, time, positionSize)) continue;
                    if (checkDivergenceSignal(symbol, divergence, "BEARISH", candle.price, time, positionSize)) continue;
                } else if ("oscelytor".equals(third)) {
                    if (checkOscelytorSignal(symbol, oscelytor, candle.price, time, positionSize)) continue;
                }
            }

            // Выход из позиции
            if (position != null) {
                if (position.type.equals("LONG") && oscelytor.crossedBelow) {
                    closeLong(position, candle.price, time, "SIGNAL_REVERSAL");
                } else if (position.type.equals("SHORT") && oscelytor.crossedAbove) {
                    closeShort(position, candle.price, time, "SIGNAL_REVERSAL");
                }
            }
        }
    }

    private boolean checkDivergenceSignal(String symbol, String divergence, String expectedType,
                                          BigDecimal price, LocalDateTime time, BigDecimal size) {
        if (divergence != null && divergence.equals(expectedType)) {
            if (!isTrendAllowed(expectedType.equals("BULLISH") ? "LONG" : "SHORT", symbol, time)) return false;

            if ("BULLISH".equals(expectedType)) {
                executeLong(symbol, price, time, size, "DIVERGENCE_" + expectedType);
            } else {
                executeShort(symbol, price, time, size, "DIVERGENCE_" + expectedType);
            }
            divergenceSignals.incrementAndGet();
            return true;
        }
        return false;
    }

    private boolean checkOscelytorSignal(String symbol, OscelytorSignal oscelytor,
                                         BigDecimal price, LocalDateTime time, BigDecimal size) {
        if (oscelytor.crossedAbove && "OVERSOLD".equals(oscelytor.zone)) {
            if (!isTrendAllowed("LONG", symbol, time)) return false;
            executeLong(symbol, price, time, size, "CROSSOVER_UP");
            crossoverSignals.incrementAndGet();
            return true;
        }
        if (oscelytor.crossedBelow && "OVERBOUGHT".equals(oscelytor.zone)) {
            if (!isTrendAllowed("SHORT", symbol, time)) return false;
            executeShort(symbol, price, time, size, "CROSSOVER_DOWN");
            crossoverSignals.incrementAndGet();
            return true;
        }
        return false;
    }

    private boolean isTrendAllowed(String direction, String symbol, LocalDateTime time) {
        if (!trendFilterEnabled) return true;

        String trend = getClosestTrend(symbol, time.toLocalDate());
        if (trend == null) return true;

        if ("LONG".equals(direction)) {
            if ("BULLISH".equals(trend) && "LONG_ONLY".equals(bullishRule)) return true;
            if ("BEARISH".equals(trend) && "SHORT_ONLY".equals(bearishRule)) return false;
            if ("NEUTRAL".equals(trend) && "BOTH".equals(neutralRule)) return true;
            return "BOTH".equals(neutralRule);
        } else {
            if ("BEARISH".equals(trend) && "SHORT_ONLY".equals(bearishRule)) return true;
            if ("BULLISH".equals(trend) && "LONG_ONLY".equals(bullishRule)) return false;
            if ("NEUTRAL".equals(trend) && "BOTH".equals(neutralRule)) return true;
            return "BOTH".equals(neutralRule);
        }
    }

    // ===================== ПОИСК СИГНАЛОВ =====================

    private String findClosestDate(String symbol, LocalDate date) {
        Map<String, OscelytorSignal> signals = oscelytorStore.get(symbol);
        if (signals == null) return null;

        for (int offset = 0; offset <= 5; offset++) {
            String checkDate = date.minusDays(offset).toString();
            if (signals.containsKey(checkDate)) return checkDate;
        }
        return null;
    }

    private String getDivergence(String symbol, String date) {
        if (date == null) return null;
        Map<String, String> signals = divergenceStore.get(symbol);
        return signals != null ? signals.get(date) : null;
    }

    private OscelytorSignal getOscelytor(String symbol, String date) {
        if (date == null) return null;
        Map<String, OscelytorSignal> signals = oscelytorStore.get(symbol);
        return signals != null ? signals.get(date) : null;
    }

    private String getClosestTrend(String symbol, LocalDate date) {
        Map<String, String> trends = trendStore.get(symbol);
        if (trends == null) return null;

        for (int offset = 0; offset <= 7; offset++) {
            String checkDate = date.minusDays(offset).toString();
            if (trends.containsKey(checkDate)) return trends.get(checkDate);
        }
        return null;
    }

    // ===================== ТОРГОВЫЕ ОПЕРАЦИИ =====================

    private BigDecimal getPositionSize() {
        return currentCapital.multiply(positionSizePercent).setScale(2, RoundingMode.HALF_UP);
    }

    private boolean checkStopLoss(Position position, BigDecimal currentPrice, LocalDateTime time) {
        if (position.type.equals("LONG")) {
            BigDecimal stopPrice = position.entryPrice.multiply(BigDecimal.ONE.subtract(stopLossPercent));
            if (currentPrice.compareTo(stopPrice) <= 0) {
                BigDecimal lossAmount = position.size.multiply(
                        position.entryPrice.subtract(currentPrice).divide(position.entryPrice, 4, RoundingMode.HALF_UP));
                currentCapital = currentCapital.add(position.size).add(lossAmount);
                recordTrade(position.symbol, "LONG", position.entryPrice, currentPrice, lossAmount,
                        time.toLocalDate().toString(), position.size, position.openTime, time, "STOP_LOSS");
                openPositions.remove(position.symbol);
                updateCapitalStats();
                stopLossExecuted.incrementAndGet();
                return true;
            }
        } else if (position.type.equals("SHORT")) {
            BigDecimal stopPrice = position.entryPrice.multiply(BigDecimal.ONE.add(stopLossPercent));
            if (currentPrice.compareTo(stopPrice) >= 0) {
                BigDecimal lossAmount = position.size.multiply(
                        currentPrice.subtract(position.entryPrice).divide(position.entryPrice, 4, RoundingMode.HALF_UP));
                currentCapital = currentCapital.add(position.size).add(lossAmount);
                recordTrade(position.symbol, "SHORT", position.entryPrice, currentPrice, lossAmount,
                        time.toLocalDate().toString(), position.size, position.openTime, time, "STOP_LOSS");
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
            BigDecimal profitPercent = currentPrice.subtract(position.entryPrice)
                    .divide(position.entryPrice, 4, RoundingMode.HALF_UP);
            profit = position.size.multiply(profitPercent);
            currentCapital = currentCapital.add(position.size).add(profit);
        } else {
            BigDecimal profitPercent = position.entryPrice.subtract(currentPrice)
                    .divide(position.entryPrice, 4, RoundingMode.HALF_UP);
            profit = position.size.multiply(profitPercent);
            currentCapital = currentCapital.add(position.size).add(profit);
        }
        recordTrade(position.symbol, position.type, position.entryPrice, currentPrice, profit,
                time.toLocalDate().toString(), position.size, position.openTime, time, "TIMEOUT");
        openPositions.remove(position.symbol);
        updateCapitalStats();
    }

    private void executeLong(String symbol, BigDecimal price, LocalDateTime time, BigDecimal size, String signal) {
        openPositions.put(symbol, new Position(symbol, "LONG", price, size, time));
        currentCapital = currentCapital.subtract(size);
        updateCapitalStats();
        System.out.println("🔵 LONG " + symbol + " [" + signal + "]: цена=" + price
                + ", размер=" + size + ", капитал=" + currentCapital.setScale(2, RoundingMode.HALF_UP));
    }

    private void executeShort(String symbol, BigDecimal price, LocalDateTime time, BigDecimal size, String signal) {
        openPositions.put(symbol, new Position(symbol, "SHORT", price, size, time));
        currentCapital = currentCapital.subtract(size);
        updateCapitalStats();
        System.out.println("🔴 SHORT " + symbol + " [" + signal + "]: цена=" + price
                + ", размер=" + size + ", капитал=" + currentCapital.setScale(2, RoundingMode.HALF_UP));
    }

    private void closeLong(Position position, BigDecimal price, LocalDateTime time, String reason) {
        BigDecimal profitPercent = price.subtract(position.entryPrice)
                .divide(position.entryPrice, 4, RoundingMode.HALF_UP);
        BigDecimal profitAmount = position.size.multiply(profitPercent);
        currentCapital = currentCapital.add(position.size).add(profitAmount);
        recordTrade(position.symbol, "LONG", position.entryPrice, price, profitAmount,
                time.toLocalDate().toString(), position.size, position.openTime, time, reason);
        openPositions.remove(position.symbol);
        updateCapitalStats();
    }

    private void closeShort(Position position, BigDecimal price, LocalDateTime time, String reason) {
        BigDecimal profitPercent = position.entryPrice.subtract(price)
                .divide(position.entryPrice, 4, RoundingMode.HALF_UP);
        BigDecimal profitAmount = position.size.multiply(profitPercent);
        currentCapital = currentCapital.add(position.size).add(profitAmount);
        recordTrade(position.symbol, "SHORT", position.entryPrice, price, profitAmount,
                time.toLocalDate().toString(), position.size, position.openTime, time, reason);
        openPositions.remove(position.symbol);
        updateCapitalStats();
    }

    // ===================== ВСПОМОГАТЕЛЬНЫЕ МЕТОДЫ =====================

    private void initTradesLogFile() {
        try {
            new File(tradesLogFile).getParentFile().mkdirs();
            try (PrintWriter writer = new PrintWriter(new FileWriter(tradesLogFile, false))) {
                writer.println("=".repeat(160));
                writer.println("📊 ЖУРНАЛ СДЕЛОК - СТОХАСТИК v3.0");
                writer.println("📅 Создан: " + LocalDateTime.now().format(DateTimeFormatter.ofPattern("yyyy-MM-dd HH:mm:ss")));
                writer.println("👤 User ID: " + userId);
                writer.println("=".repeat(160));
                writer.println();
                writer.printf("%-4s | %-12s | %-6s | %-12s | %-19s | %-19s | %-10s | %-10s | %-12s | %s%n",
                        "№", "СИМВОЛ", "ТИП", "СИГНАЛ", "ВРЕМЯ ВХОДА", "ВРЕМЯ ВЫХОДА",
                        "ЦЕНА ВХ", "ЦЕНА ВЫХ", "ПРИБЫЛЬ", "ДАТА");
                writer.println("-".repeat(160));
            }
        } catch (Exception e) {
            System.err.println("Failed to create trades log: " + e.getMessage());
        }
    }

    private void recordTrade(String symbol, String type, BigDecimal entryPrice, BigDecimal exitPrice,
                             BigDecimal profit, String date, BigDecimal size,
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

        try (PrintWriter writer = new PrintWriter(new FileWriter(tradesLogFile, true))) {
            String buyStr = buyTime != null ? buyTime.format(DATE_FORMATTER) : "N/A";
            String sellStr = sellTime != null ? sellTime.format(DATE_FORMATTER) : "OPEN";
            writer.printf("%-4d | %-12s | %-6s | %-12s | %-19s | %-19s | %-10.2f | %-10.2f | %+12.2f | %s%n",
                    trade.id, trade.symbol, trade.type, trade.reason, buyStr, sellStr,
                    trade.entryPrice, trade.exitPrice, trade.profit, trade.date);
        } catch (Exception ignored) {}
    }

    private void updateCapitalStats() {
        if (currentCapital.compareTo(maxCapital) > 0) maxCapital = currentCapital;
        if (currentCapital.compareTo(minCapital) < 0) minCapital = currentCapital;
        if (currentCapital.compareTo(BigDecimal.ZERO) <= 0 && !isBankrupt) {
            isBankrupt = true;
            bankruptcyDate = lastProcessedMinute != null ? lastProcessedMinute.toLocalDate().toString() : "UNKNOWN";
            System.err.println("💀 БАНКРОТСТВО " + bankruptcyDate + "! Капитал = 0");
        }
    }

    private void closeAllPositions() {
        if (openPositions.isEmpty()) return;

        System.out.println("🔒 Закрытие " + openPositions.size() + " открытых позиций...");
        LocalDateTime now = LocalDateTime.now();

        for (Map.Entry<String, Position> entry : new HashMap<>(openPositions).entrySet()) {
            Position position = entry.getValue();
            BigDecimal finalPrice = lastPrices.getOrDefault(position.symbol, position.entryPrice);
            BigDecimal profit;

            if (position.type.equals("LONG")) {
                profit = position.size.multiply(
                        finalPrice.subtract(position.entryPrice).divide(position.entryPrice, 4, RoundingMode.HALF_UP));
            } else {
                profit = position.size.multiply(
                        position.entryPrice.subtract(finalPrice).divide(position.entryPrice, 4, RoundingMode.HALF_UP));
            }

            currentCapital = currentCapital.add(position.size).add(profit);
            recordTrade(position.symbol, position.type, position.entryPrice, finalPrice, profit,
                    now.toLocalDate().toString(), position.size, position.openTime, now, "FORCED_CLOSE");
        }
        openPositions.clear();
        updateCapitalStats();
    }

    private void saveReport() {
        try {
            new File(reportFile).getParentFile().mkdirs();
            try (PrintWriter writer = new PrintWriter(new FileWriter(reportFile, false))) {
                writer.println("=".repeat(80));
                writer.println("📈 СТРАТЕГИЯ СТОХАСТИКА - ОТЧЁТ");
                writer.println("=".repeat(80));
                writer.println("👤 User ID: " + userId);
                writer.println("📅 Отчёт: " + LocalDateTime.now().format(DateTimeFormatter.ofPattern("yyyy-MM-dd HH:mm:ss")));
                writer.println();
                writer.println("💰 КАПИТАЛ:");
                writer.println("   Начальный: " + initialCapital.setScale(2, RoundingMode.HALF_UP));
                writer.println("   Финальный: " + currentCapital.setScale(2, RoundingMode.HALF_UP));
                BigDecimal totalReturn = currentCapital.subtract(initialCapital);
                BigDecimal percentReturn = totalReturn.multiply(new BigDecimal("100"))
                        .divide(initialCapital, 2, RoundingMode.HALF_UP);
                writer.println("   Прибыль:   " + totalReturn.setScale(2, RoundingMode.HALF_UP) + " (" + percentReturn + "%)");
                writer.println();
                writer.println("📊 СТАТИСТИКА:");
                writer.println("   Минут:           " + formatNumber(minutesProcessed.get()));
                writer.println("   Дивергенций:     " + divergenceSignals.get());
                writer.println("   Кроссоверов:     " + crossoverSignals.get());
                writer.println("   Стоп-лосс:       " + stopLossExecuted.get());
                writer.println("   Сделок:          " + trades.size());
                long profitable = trades.stream().filter(t -> t.profit.compareTo(BigDecimal.ZERO) > 0).count();
                writer.println("   Win rate:        " + (trades.isEmpty() ? 0 : profitable * 100 / trades.size()) + "%");
                if (isBankrupt) writer.println("   💀 БАНКРОТСТВО: " + bankruptcyDate);
                writer.println("=".repeat(80));
            }
        } catch (Exception e) {
            System.err.println("Failed to save report: " + e.getMessage());
        }
    }

    private void printReport() {
        System.out.println("");
        System.out.println("=".repeat(80));
        System.out.println("📈 СТОХАСТИК - ИТОГИ");
        System.out.println("=".repeat(80));
        System.out.println("   Капитал: " + currentCapital.setScale(2, RoundingMode.HALF_UP));
        BigDecimal totalReturn = currentCapital.subtract(initialCapital);
        BigDecimal percentReturn = totalReturn.multiply(new BigDecimal("100"))
                .divide(initialCapital, 2, RoundingMode.HALF_UP);
        System.out.println("   Прибыль: " + totalReturn.setScale(2, RoundingMode.HALF_UP) + " (" + percentReturn + "%)");
        System.out.println("   Сделок:  " + trades.size());
        long profitable = trades.stream().filter(t -> t.profit.compareTo(BigDecimal.ZERO) > 0).count();
        System.out.println("   Win rate: " + (trades.isEmpty() ? 0 : profitable * 100 / trades.size()) + "%");
        if (isBankrupt) System.out.println("   💀 БАНКРОТСТВО: " + bankruptcyDate);
        System.out.println("=".repeat(80));
    }

    // ===================== KAFKA UTILS =====================

    private Properties createConsumerProperties(String groupId) {
        Properties props = new Properties();
        props.put(ConsumerConfig.BOOTSTRAP_SERVERS_CONFIG, bootstrapServers);
        props.put(ConsumerConfig.GROUP_ID_CONFIG, groupId);
        props.put(ConsumerConfig.KEY_DESERIALIZER_CLASS_CONFIG, StringDeserializer.class.getName());
        props.put(ConsumerConfig.VALUE_DESERIALIZER_CLASS_CONFIG, StringDeserializer.class.getName());
        props.put(ConsumerConfig.AUTO_OFFSET_RESET_CONFIG, "earliest");
        props.put(ConsumerConfig.ENABLE_AUTO_COMMIT_CONFIG, "true");
        return props;
    }

    // ===================== PARAM UTILS =====================

    private BigDecimal getBigDecimalParam(Map<String, Object> params, String key, BigDecimal defaultValue) {
        if (params == null || !params.containsKey(key)) return defaultValue;
        Object value = params.get(key);
        if (value instanceof Number) return new BigDecimal(value.toString());
        try { return new BigDecimal(value.toString()); } catch (NumberFormatException e) { return defaultValue; }
    }

    private int getIntParam(Map<String, Object> params, String key, int defaultValue) {
        if (params == null || !params.containsKey(key)) return defaultValue;
        Object value = params.get(key);
        if (value instanceof Number) return ((Number) value).intValue();
        try { return Integer.parseInt(value.toString()); } catch (NumberFormatException e) { return defaultValue; }
    }

    private boolean getBooleanParam(Map<String, Object> params, String key, boolean defaultValue) {
        if (params == null || !params.containsKey(key)) return defaultValue;
        Object value = params.get(key);
        if (value instanceof Boolean) return (Boolean) value;
        return Boolean.parseBoolean(value.toString());
    }

    private String getStringParam(Map<String, Object> params, String key, String defaultValue) {
        if (params == null || !params.containsKey(key)) return defaultValue;
        return params.get(key).toString();
    }

    private String formatNumber(long number) {
        return String.format("%,d", number);
    }

    // ===================== ВНУТРЕННИЕ КЛАССЫ =====================

    private static class OscelytorSignal {
        BigDecimal slowK = BigDecimal.ZERO;
        BigDecimal slowD = BigDecimal.ZERO;
        String zone = "NEUTRAL";
        boolean crossedAbove = false;
        boolean crossedBelow = false;
    }

    private static class MinuteCandle {
        String symbol;
        BigDecimal price;
        LocalDateTime time;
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
        String reason;
    }
}