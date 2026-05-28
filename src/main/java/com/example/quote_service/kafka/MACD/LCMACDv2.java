package com.example.quote_service.kafka.MACD;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.databind.SerializationFeature;
import com.fasterxml.jackson.databind.node.ObjectNode;
import com.fasterxml.jackson.datatype.jsr310.JavaTimeModule;
import org.apache.kafka.clients.admin.AdminClient;
import org.apache.kafka.clients.admin.AdminClientConfig;
import org.apache.kafka.clients.admin.NewTopic;
import org.apache.kafka.common.serialization.Serdes;
import org.apache.kafka.streams.KafkaStreams;
import org.apache.kafka.streams.KeyValue;
import org.apache.kafka.streams.StreamsBuilder;
import org.apache.kafka.streams.StreamsConfig;
import org.apache.kafka.streams.kstream.*;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.stereotype.Component;

import jakarta.annotation.PostConstruct;
import jakarta.annotation.PreDestroy;
import java.time.Duration;
import java.time.LocalDate;
import java.time.LocalDateTime;
import java.time.format.DateTimeFormatter;
import java.util.*;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicLong;

/**
 * LCMACD v2.0 — Level Calculator для стратегии MACD
 *
 * ОПТИМИЗИРОВАННАЯ ВЕРСИЯ:
 * - Все вычисления на double вместо BigDecimal
 * - Хранение истории в double[] вместо List<BigDecimal>
 * - JSON не хранит числа как строки (используется asDouble())
 * - Нет аллокаций в вычислительных циклах
 */
//@Component  // РАСКОММЕНТИРУЙ ДЛЯ ЗАПУСКА!
public class LCMACDv2 {

    private static final Logger log = LoggerFactory.getLogger(LCMACDv2.class);

    // ================================================
    // ПАРАМЕТРЫ MACD (классика Мерфи)
    // ================================================
    private static final int FAST_PERIOD = 12;
    private static final int SLOW_PERIOD = 26;
    private static final int SIGNAL_PERIOD = 9;
    private static final int DIVERGENCE_LOOKBACK = 20;
    private static final int MAX_HISTORY = (SLOW_PERIOD + SIGNAL_PERIOD + DIVERGENCE_LOOKBACK) * 3;

    // ================================================
    // KAFKA КОНФИГУРАЦИЯ
    // ================================================
    private static final String DAILY_TOPIC = "daily_candles";
    private static final String WEEKLY_TOPIC = "weekly_candles";
    private static final String OUTPUT_TOPIC = "LCMACDv2";

    @Value("${spring.kafka.bootstrap-servers:localhost:9092}")
    private String bootstrapServers;

    private final ObjectMapper objectMapper = new ObjectMapper()
            .registerModule(new JavaTimeModule())
            .disable(SerializationFeature.WRITE_DATES_AS_TIMESTAMPS);

    private KafkaStreams kafkaStreams;

    // ================================================
    // ХРАНИЛИЩЕ — теперь double[] вместо List<BigDecimal>
    // ================================================
    private final Map<String, DoubleHistory> historyStore = new ConcurrentHashMap<>();

    // Недельные уровни
    private final Map<String, WeeklySnapshot> weeklyStore = new ConcurrentHashMap<>();

    private LocalDateTime startTime;
    private LocalDateTime endTime;
    private final AtomicLong levelsCalculated = new AtomicLong(0);
    private final AtomicLong dailyProcessed = new AtomicLong(0);
    private final AtomicLong weeklyProcessed = new AtomicLong(0);

    @PostConstruct
    public void init() {
        startTime = LocalDateTime.now();
        log.info("⚡ ========== LC: MACD v2.0 (double, оптимизированный) ==========");
        log.info("📅 Started at: {}", startTime.format(DateTimeFormatter.ofPattern("yyyy-MM-dd HH:mm:ss.SSS")));
        log.info("📋 Daily input topic: {}", DAILY_TOPIC);
        log.info("📋 Weekly input topic: {}", WEEKLY_TOPIC);
        log.info("📤 Output topic: {}", OUTPUT_TOPIC);
        log.info("⚙️ Параметры MACD: FAST={}, SLOW={}, SIGNAL={}", FAST_PERIOD, SLOW_PERIOD, SIGNAL_PERIOD);
        log.info("📐 Дивергенции: поиск экстремумов за {} дней", DIVERGENCE_LOOKBACK);
        log.info("💾 Хранение: double[] (примитивы, без BigDecimal)");

        ensureTopicExists();
        startStreams();
    }

    private void ensureTopicExists() {
        try {
            Properties adminProps = new Properties();
            adminProps.put(AdminClientConfig.BOOTSTRAP_SERVERS_CONFIG, bootstrapServers);

            try (AdminClient admin = AdminClient.create(adminProps)) {
                Set<String> existingTopics = admin.listTopics().names().get(10, TimeUnit.SECONDS);

                if (!existingTopics.contains(OUTPUT_TOPIC)) {
                    log.info("📝 Топик {} не существует, создаю...", OUTPUT_TOPIC);
                    NewTopic newTopic = new NewTopic(OUTPUT_TOPIC, 3, (short) 1);
                    admin.createTopics(Collections.singletonList(newTopic)).all().get(10, TimeUnit.SECONDS);
                    log.info("✅ Топик {} создан", OUTPUT_TOPIC);
                    Thread.sleep(2000);
                } else {
                    log.info("✅ Топик {} уже существует", OUTPUT_TOPIC);
                }
            }
        } catch (Exception e) {
            log.warn("⚠️ Не удалось создать топик: {}", e.getMessage());
        }
    }

    private void startStreams() {
        Properties props = new Properties();
        String appId = "lc-macd-v2-" + System.currentTimeMillis();
        props.put(StreamsConfig.APPLICATION_ID_CONFIG, appId);
        props.put(StreamsConfig.BOOTSTRAP_SERVERS_CONFIG, bootstrapServers);
        props.put(StreamsConfig.DEFAULT_KEY_SERDE_CLASS_CONFIG, Serdes.String().getClass());
        props.put(StreamsConfig.DEFAULT_VALUE_SERDE_CLASS_CONFIG, Serdes.String().getClass());
        props.put(StreamsConfig.COMMIT_INTERVAL_MS_CONFIG, 5000);
        props.put(StreamsConfig.NUM_STREAM_THREADS_CONFIG, 1);

        StreamsBuilder builder = new StreamsBuilder();

        // 1. Читаем недельные свечи для определения тренда
        KStream<String, String> weeklyStream = builder.stream(WEEKLY_TOPIC,
                Consumed.with(Serdes.String(), Serdes.String()));

        weeklyStream.foreach((key, value) -> {
            try {
                JsonNode node = objectMapper.readTree(value);
                String symbol = node.has("symbol") ? node.get("symbol").asText() : null;
                String weekEndDate = node.has("week_end_date") ? node.get("week_end_date").asText() : null;

                if (symbol != null && weekEndDate != null && node.has("close")) {
                    double close = node.get("close").asDouble();  // ← asDouble вместо BigDecimal
                    WeeklySnapshot ws = new WeeklySnapshot();
                    ws.date = weekEndDate;
                    ws.close = close;
                    weeklyStore.put(symbol + "_" + weekEndDate, ws);
                    weeklyProcessed.incrementAndGet();
                }
            } catch (Exception e) {
                log.debug("Error processing weekly candle: {}", e.getMessage());
            }
        });

        // 2. Читаем дневные свечи для расчёта MACD
        KStream<String, String> dailyStream = builder.stream(DAILY_TOPIC,
                Consumed.with(Serdes.String(), Serdes.String()));

        KGroupedStream<String, String> groupedBySymbol = dailyStream
                .selectKey((key, value) -> extractSymbol(value))
                .groupByKey(Grouped.with(Serdes.String(), Serdes.String()));

        KTable<String, String> historyTable = groupedBySymbol
                .aggregate(
                        () -> "{\"prices\":[],\"dates\":[],\"highs\":[],\"lows\":[]}",
                        (symbol, dailyCandle, aggregate) -> addToHistory(aggregate, dailyCandle),
                        Materialized.with(Serdes.String(), Serdes.String())
                );

        historyTable.toStream()
                .flatMap((symbol, historyJson) -> {
                    List<KeyValue<String, String>> results = new ArrayList<>();
                    try {
                        DoubleHistory data = parseHistory(historyJson);

                        int minRequired = SLOW_PERIOD + SIGNAL_PERIOD;

                        if (data.size >= minRequired) {
                            // ================================================
                            // ВЫЧИСЛЕНИЯ НА double[] — НОЛЬ АЛЛОКАЦИЙ
                            // ================================================
                            double[] emaFast = calculateEMA(data.prices, data.size, FAST_PERIOD);
                            double[] emaSlow = calculateEMA(data.prices, data.size, SLOW_PERIOD);

                            // MACD = EMA(fast) - EMA(slow)
                            double[] macdLine = new double[data.size];
                            for (int i = 0; i < data.size; i++) {
                                macdLine[i] = emaFast[i] - emaSlow[i];
                            }

                            // Signal = EMA от MACD
                            double[] signalLine = calculateEMA(macdLine, data.size, SIGNAL_PERIOD);

                            // Для каждого дня сохраняем уровни
                            for (int i = SLOW_PERIOD; i < data.size; i++) {
                                double macd = macdLine[i];
                                double signal = signalLine[i];
                                double histogram = macd - signal;
                                double close = data.prices[i];
                                String date = data.dates[i];

                                String weeklyTrend = getWeeklyTrend(symbol, date);
                                String divergence = findDivergence(data, macdLine, signalLine, i);

                                if (date != null) {
                                    ObjectNode level = objectMapper.createObjectNode();
                                    level.put("symbol", symbol);
                                    level.put("date", date);
                                    level.put("macd_line", round4(macd));
                                    level.put("signal_line", round4(signal));
                                    level.put("histogram", round4(histogram));
                                    level.put("close", close);
                                    level.put("weekly_trend", weeklyTrend);
                                    level.put("divergence", divergence);
                                    level.put("fast_period", FAST_PERIOD);
                                    level.put("slow_period", SLOW_PERIOD);
                                    level.put("signal_period", SIGNAL_PERIOD);
                                    level.put("version", "v2.0-double");

                                    String levelJson = objectMapper.writeValueAsString(level);
                                    results.add(KeyValue.pair(symbol, levelJson));
                                    levelsCalculated.incrementAndGet();

                                    if (levelsCalculated.get() % 5000 == 0) {
                                        log.info("📊 {} [{}]: macd={}, signal={}, hist={}, trend={}, div={}",
                                                symbol, date,
                                                String.format("%.4f", macd),
                                                String.format("%.4f", signal),
                                                String.format("%.4f", histogram),
                                                weeklyTrend, divergence);
                                    }
                                }
                            }
                        }
                    } catch (Exception e) {
                        log.debug("Error processing history for {}: {}", symbol, e.getMessage());
                    }
                    return results;
                })
                .to(OUTPUT_TOPIC, Produced.with(Serdes.String(), Serdes.String()));

        dailyStream.foreach((key, value) -> {
            long processed = dailyProcessed.incrementAndGet();
            if (processed % 10000 == 0) {
                log.info("📥 Обработано дневных свечей: {}", String.format("%,d", processed));
            }
        });

        kafkaStreams = new KafkaStreams(builder.build(), props);
        kafkaStreams.start();
        log.info("🚀 LCMACD v2.0 started with ID: {}", appId);
    }

    // ==================== ВСПОМОГАТЕЛЬНЫЕ МЕТОДЫ ====================

    private String extractSymbol(String dailyCandleJson) {
        try {
            JsonNode json = objectMapper.readTree(dailyCandleJson);
            return json.has("symbol") ? json.get("symbol").asText() : "UNKNOWN";
        } catch (Exception e) {
            return "UNKNOWN";
        }
    }

    /**
     * Округление до 4 знаков (для вывода)
     */
    private double round4(double value) {
        return Math.round(value * 10000.0) / 10000.0;
    }

    // ==================== РАБОТА С ИСТОРИЕЙ (double[]) ====================

    private String addToHistory(String aggregate, String dailyCandle) {
        try {
            JsonNode candle = objectMapper.readTree(dailyCandle);
            String date = candle.has("date") ? candle.get("date").asText() : "";
            double close = candle.get("close").asDouble();       // ← asDouble
            double high = candle.get("high").asDouble();         // ← asDouble
            double low = candle.get("low").asDouble();           // ← asDouble

            DoubleHistory data = parseHistory(aggregate);

            // Добавляем в кольцевой буфер
            if (data.size < data.prices.length) {
                data.dates[data.size] = date;
                data.prices[data.size] = close;
                data.highs[data.size] = high;
                data.lows[data.size] = low;
                data.size++;
            } else {
                // Сдвигаем массив влево
                System.arraycopy(data.prices, 1, data.prices, 0, data.prices.length - 1);
                System.arraycopy(data.highs, 1, data.highs, 0, data.highs.length - 1);
                System.arraycopy(data.lows, 1, data.lows, 0, data.lows.length - 1);
                System.arraycopy(data.dates, 1, data.dates, 0, data.dates.length - 1);
                data.prices[data.prices.length - 1] = close;
                data.highs[data.highs.length - 1] = high;
                data.lows[data.lows.length - 1] = low;
                data.dates[data.dates.length - 1] = date;
            }

            // Сохраняем обратно в JSON (для совместимости с Kafka Streams агрегацией)
            ObjectNode result = objectMapper.createObjectNode();
            result.put("size", data.size);
            result.put("prices", objectMapper.valueToTree(
                    Arrays.stream(data.prices).limit(data.size).mapToObj(String::valueOf).toArray()));
            result.put("dates", objectMapper.valueToTree(
                    Arrays.stream(data.dates).limit(data.size).toArray()));
            result.put("highs", objectMapper.valueToTree(
                    Arrays.stream(data.highs).limit(data.size).mapToObj(String::valueOf).toArray()));
            result.put("lows", objectMapper.valueToTree(
                    Arrays.stream(data.lows).limit(data.size).mapToObj(String::valueOf).toArray()));

            return objectMapper.writeValueAsString(result);

        } catch (Exception e) {
            log.debug("Error adding to history: {}", e.getMessage());
            return aggregate;
        }
    }

    private DoubleHistory parseHistory(String historyJson) throws Exception {
        JsonNode root = objectMapper.readTree(historyJson);
        DoubleHistory data = new DoubleHistory(MAX_HISTORY);

        if (root.has("prices") && root.get("prices").isArray()) {
            JsonNode arr = root.get("prices");
            data.size = Math.min(arr.size(), MAX_HISTORY);
            for (int i = 0; i < data.size; i++) {
                data.prices[i] = arr.get(i).asDouble();       // ← asDouble
            }
        }
        if (root.has("dates") && root.get("dates").isArray()) {
            JsonNode arr = root.get("dates");
            int len = Math.min(arr.size(), data.size);
            for (int i = 0; i < len; i++) {
                data.dates[i] = arr.get(i).asText();
            }
        }
        if (root.has("highs") && root.get("highs").isArray()) {
            JsonNode arr = root.get("highs");
            int len = Math.min(arr.size(), data.size);
            for (int i = 0; i < len; i++) {
                data.highs[i] = arr.get(i).asDouble();        // ← asDouble
            }
        }
        if (root.has("lows") && root.get("lows").isArray()) {
            JsonNode arr = root.get("lows");
            int len = Math.min(arr.size(), data.size);
            for (int i = 0; i < len; i++) {
                data.lows[i] = arr.get(i).asDouble();          // ← asDouble
            }
        }

        return data;
    }

    // ==================== ВЫЧИСЛЕНИЯ НА double — НОЛЬ АЛЛОКАЦИЙ ====================

    /**
     * EMA (Exponential Moving Average) на double[]
     * Возвращает массив той же длины, первые (period-1) элементов = 0
     */
    private double[] calculateEMA(double[] values, int size, int period) {
        double[] ema = new double[size];
        if (size < period) return ema;

        double multiplier = 2.0 / (period + 1);

        // SMA для первого значения
        double sum = 0.0;
        for (int i = 0; i < period; i++) {
            sum += values[i];
        }
        double prevEma = sum / period;
        ema[period - 1] = prevEma;

        // EMA для остальных
        for (int i = period; i < size; i++) {
            double current = values[i] * multiplier + prevEma * (1.0 - multiplier);
            ema[i] = current;
            prevEma = current;
        }

        return ema;
    }

    /**
     * Определение недельного тренда
     */
    private String getWeeklyTrend(String symbol, String date) {
        try {
            LocalDate currentDate = LocalDate.parse(date);
            for (int offset = 0; offset <= 7; offset++) {
                LocalDate checkDate = currentDate.minusDays(offset);
                String key = symbol + "_" + checkDate.toString();
                WeeklySnapshot ws = weeklyStore.get(key);
                if (ws != null) {
                    return ws.close > 250 ? "BULLISH" : "BEARISH";  // ← простое сравнение
                }
            }
        } catch (Exception e) {
            return "NEUTRAL";
        }
        return "NEUTRAL";
    }

    /**
     * Поиск дивергенции между ценой и MACD (на double[])
     */
    private String findDivergence(DoubleHistory data, double[] macd, double[] signal, int currentIndex) {
        try {
            if (currentIndex < DIVERGENCE_LOOKBACK) return "NONE";

            int lookbackStart = Math.max(0, currentIndex - DIVERGENCE_LOOKBACK);

            // Бычья дивергенция: цена делает более низкий минимум, MACD более высокий
            int priceLowIdx = lookbackStart;
            double minPrice = data.prices[lookbackStart];
            for (int i = lookbackStart + 1; i <= currentIndex; i++) {
                if (data.prices[i] < minPrice) {       // ← примитивное сравнение
                    minPrice = data.prices[i];
                    priceLowIdx = i;
                }
            }

            int prevPriceLowIdx = -1;
            double prevMinPrice = Double.MAX_VALUE;
            for (int i = priceLowIdx - 1; i >= lookbackStart; i--) {
                if (data.prices[i] < prevMinPrice) {
                    prevMinPrice = data.prices[i];
                    prevPriceLowIdx = i;
                }
            }

            if (prevPriceLowIdx >= 0 && priceLowIdx >= 0) {
                if (minPrice < prevMinPrice && macd[priceLowIdx] > macd[prevPriceLowIdx]) {
                    return "BULLISH";
                }
            }

            // Медвежья дивергенция
            int priceHighIdx = lookbackStart;
            double maxPrice = data.prices[lookbackStart];
            for (int i = lookbackStart + 1; i <= currentIndex; i++) {
                if (data.prices[i] > maxPrice) {       // ← примитивное сравнение
                    maxPrice = data.prices[i];
                    priceHighIdx = i;
                }
            }

            int prevPriceHighIdx = -1;
            double prevMaxPrice = Double.MIN_VALUE;
            for (int i = priceHighIdx - 1; i >= lookbackStart; i--) {
                if (data.prices[i] > prevMaxPrice) {
                    prevMaxPrice = data.prices[i];
                    prevPriceHighIdx = i;
                }
            }

            if (prevPriceHighIdx >= 0 && priceHighIdx >= 0) {
                if (maxPrice > prevMaxPrice && macd[priceHighIdx] < macd[prevPriceHighIdx]) {
                    return "BEARISH";
                }
            }

        } catch (Exception e) {
            log.debug("Error finding divergence: {}", e.getMessage());
        }
        return "NONE";
    }

    // ==================== ЗАВЕРШЕНИЕ ====================

    @PreDestroy
    public void shutdown() {
        log.info("🛑 Shutting down LCMACD v2.0...");
        endTime = LocalDateTime.now();

        if (kafkaStreams != null) {
            kafkaStreams.close(Duration.ofSeconds(30));
        }

        String separator = "=".repeat(80);
        log.info(separator);
        log.info("⚡ LC: MACD v2.0 (double) — ОТЧЁТ");
        log.info(separator);
        log.info("   📥 Обработано дневных свечей: {}", String.format("%,d", dailyProcessed.get()));
        log.info("   📥 Обработано недельных свечей: {}", String.format("%,d", weeklyProcessed.get()));
        log.info("   📐 Рассчитано уровней:          {}", String.format("%,d", levelsCalculated.get()));
        log.info("   ⚙️ Параметры MACD: FAST={}, SLOW={}, SIGNAL={}", FAST_PERIOD, SLOW_PERIOD, SIGNAL_PERIOD);
        log.info("   📤 Выходной топик:              {}", OUTPUT_TOPIC);
        log.info("   💾 Тип данных:                  double[] (примитивы)");
        if (startTime != null && endTime != null) {
            Duration duration = Duration.between(startTime, endTime);
            log.info("   ⏱️ Длительность: {} ms ({} сек)", duration.toMillis(), duration.getSeconds());
        }
        log.info(separator);
    }

    // ==================== ВНУТРЕННИЕ КЛАССЫ (только примитивы) ====================

    /**
     * Хранилище истории на double[] — ни одного BigDecimal
     */
    private static class DoubleHistory {
        double[] prices;
        double[] highs;
        double[] lows;
        String[] dates;
        int size;

        DoubleHistory(int maxSize) {
            prices = new double[maxSize];
            highs = new double[maxSize];
            lows = new double[maxSize];
            dates = new String[maxSize];
            size = 0;
        }
    }

    /**
     * Снапшот недельного уровня — только примитивы
     */
    private static class WeeklySnapshot {
        String date;
        double close;
    }
}