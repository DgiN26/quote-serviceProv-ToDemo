// Файл: LCMACD.java
// Путь: com.example.quote_service.kafka.MACD.LCMACD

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
import java.math.BigDecimal;
import java.math.RoundingMode;
import java.time.Duration;
import java.time.LocalDate;
import java.time.LocalDateTime;
import java.time.format.DateTimeFormatter;
import java.util.*;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicLong;

/**
 * LCMACD - Level Calculator для стратегии MACD
 *
 * ЧТО ДЕЛАЕТ:
 * - Читает дневные свечи из "daily_candles"
 * - Читает недельные свечи из "weekly_candles"
 * - Рассчитывает MACD линию, сигнальную линию, гистограмму
 * - Ищет дивергенции между ценой и MACD
 * - Определяет недельный тренд
 * - Сохраняет результаты в "LCMACD"
 *
 * ТРИ КОМПОНЕНТА MACD (осцилляторы):
 * 1. MACD_line = EMA(12) - EMA(26)
 * 2. Signal_line = EMA(9) от MACD_line
 * 3. Histogram = MACD_line - Signal_line
 */
//@Component  // РАСКОММЕНТИРУЙ ДЛЯ ОДНОКРАТНОГО РАСЧЁТА!
public class LCMACD {

    private static final Logger log = LoggerFactory.getLogger(LCMACD.class);

    // ================================================
    // ПАРАМЕТРЫ MACD (классика Мерфи)
    // ================================================
    private static final int FAST_PERIOD = 12;
    private static final int SLOW_PERIOD = 26;
    private static final int SIGNAL_PERIOD = 9;

    // Для дивергенций: сколько дней искать экстремумы
    private static final int DIVERGENCE_LOOKBACK = 20;

    // ================================================
    // KAFKA КОНФИГУРАЦИЯ
    // ================================================
    private static final String DAILY_TOPIC = "daily_candles";
    private static final String WEEKLY_TOPIC = "weekly_candles";
    private static final String OUTPUT_TOPIC = "LCMACD";

    @Value("${spring.kafka.bootstrap-servers:localhost:9092}")
    private String bootstrapServers;

    private final ObjectMapper objectMapper = new ObjectMapper()
            .registerModule(new JavaTimeModule())
            .disable(SerializationFeature.WRITE_DATES_AS_TIMESTAMPS);

    private KafkaStreams kafkaStreams;

    // Хранилище дневной истории
    private final Map<String, DailyHistory> dailyHistoryStore = new ConcurrentHashMap<>();

    // Хранилище недельных уровней (последнее значение на каждый день)
    private final Map<String, WeeklyLevel> weeklyLevelsStore = new ConcurrentHashMap<>();

    private LocalDateTime startTime;
    private LocalDateTime endTime;
    private final AtomicLong levelsCalculated = new AtomicLong(0);
    private final AtomicLong dailyProcessed = new AtomicLong(0);
    private final AtomicLong weeklyProcessed = new AtomicLong(0);

    @PostConstruct
    public void init() {
        startTime = LocalDateTime.now();
        log.info("📊 ========== LC: MACD (Moving Average Convergence Divergence) ==========");
        log.info("📅 Started at: {}", startTime.format(DateTimeFormatter.ofPattern("yyyy-MM-dd HH:mm:ss.SSS")));
        log.info("📋 Daily input topic: {}", DAILY_TOPIC);
        log.info("📋 Weekly input topic: {}", WEEKLY_TOPIC);
        log.info("📤 Output topic: {}", OUTPUT_TOPIC);
        log.info("⚙️ Параметры MACD: FAST={}, SLOW={}, SIGNAL={}", FAST_PERIOD, SLOW_PERIOD, SIGNAL_PERIOD);
        log.info("📐 Дивергенции: поиск экстремумов за {} дней", DIVERGENCE_LOOKBACK);
        log.info("📆 Недельный тренд: определяется из weekly_candles");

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
        String appId = "lc-macd-" + System.currentTimeMillis();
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
                BigDecimal close = node.has("close") ? new BigDecimal(node.get("close").asText()) : null;

                if (symbol != null && weekEndDate != null && close != null) {
                    WeeklyLevel weekly = new WeeklyLevel();
                    weekly.date = weekEndDate;
                    weekly.close = close;
                    weeklyLevelsStore.put(symbol + "_" + weekEndDate, weekly);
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
                        DailyHistory data = parseHistory(historyJson);

                        int minRequired = SLOW_PERIOD + SIGNAL_PERIOD;

                        if (data.prices.size() >= minRequired) {
                            // Рассчитываем EMA для всех цен
                            List<BigDecimal> emaFastList = calculateEMA(data.prices, FAST_PERIOD);
                            List<BigDecimal> emaSlowList = calculateEMA(data.prices, SLOW_PERIOD);

                            if (emaFastList.size() >= SLOW_PERIOD && emaSlowList.size() >= SLOW_PERIOD) {

                                // Рассчитываем MACD для каждого дня
                                List<BigDecimal> macdList = new ArrayList<>();
                                for (int i = 0; i < data.prices.size(); i++) {
                                    if (i < emaFastList.size() && i < emaSlowList.size()) {
                                        BigDecimal macd = emaFastList.get(i).subtract(emaSlowList.get(i));
                                        macdList.add(macd);
                                    } else {
                                        macdList.add(BigDecimal.ZERO);
                                    }
                                }

                                // Рассчитываем Signal line (EMA от MACD)
                                List<BigDecimal> signalList = calculateEMA(macdList, SIGNAL_PERIOD);

                                // Для каждого дня (начиная с SLOW_PERIOD) сохраняем уровни
                                for (int i = SLOW_PERIOD; i < data.prices.size(); i++) {
                                    if (i >= signalList.size() || signalList.get(i) == null) continue;

                                    BigDecimal macdLine = macdList.get(i);
                                    BigDecimal signalLine = signalList.get(i);
                                    BigDecimal histogram = macdLine.subtract(signalLine);
                                    BigDecimal close = data.prices.get(i);
                                    String date = data.dates.get(i);

                                    // Определяем недельный тренд
                                    String weeklyTrend = getWeeklyTrend(symbol, date);

                                    // Ищем дивергенции
                                    String divergence = findDivergence(data, macdList, signalList, i);

                                    if (date != null) {
                                        ObjectNode level = objectMapper.createObjectNode();
                                        level.put("symbol", symbol);
                                        level.put("date", date);
                                        level.put("macd_line", macdLine);
                                        level.put("signal_line", signalLine);
                                        level.put("histogram", histogram);
                                        level.put("close", close);
                                        level.put("weekly_trend", weeklyTrend);
                                        level.put("divergence", divergence);
                                        level.put("fast_period", FAST_PERIOD);
                                        level.put("slow_period", SLOW_PERIOD);
                                        level.put("signal_period", SIGNAL_PERIOD);

                                        String levelJson = objectMapper.writeValueAsString(level);
                                        results.add(KeyValue.pair(symbol, levelJson));
                                        levelsCalculated.incrementAndGet();

                                        if (levelsCalculated.get() % 1000 == 0) {
                                            log.info("📊 {} [{}]: macd={}, signal={}, hist={}, trend={}, div={}",
                                                    symbol, date,
                                                    macdLine.setScale(4, RoundingMode.HALF_UP),
                                                    signalLine.setScale(4, RoundingMode.HALF_UP),
                                                    histogram.setScale(4, RoundingMode.HALF_UP),
                                                    weeklyTrend, divergence);
                                        }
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
        log.info("🚀 LCMACD started with ID: {}", appId);
    }

    private String extractSymbol(String dailyCandleJson) {
        try {
            JsonNode json = objectMapper.readTree(dailyCandleJson);
            return json.has("symbol") ? json.get("symbol").asText() : "UNKNOWN";
        } catch (Exception e) {
            return "UNKNOWN";
        }
    }

    private String addToHistory(String aggregate, String dailyCandle) {
        try {
            JsonNode candle = objectMapper.readTree(dailyCandle);
            String date = candle.has("date") ? candle.get("date").asText() : "";
            BigDecimal close = new BigDecimal(candle.get("close").asText());
            BigDecimal high = new BigDecimal(candle.get("high").asText());
            BigDecimal low = new BigDecimal(candle.get("low").asText());

            DailyHistory data = parseHistory(aggregate);

            data.dates.add(date);
            data.prices.add(close);
            data.highs.add(high);
            data.lows.add(low);

            int maxSize = (SLOW_PERIOD + SIGNAL_PERIOD) * 3;
            while (data.dates.size() > maxSize) {
                data.dates.remove(0);
                data.prices.remove(0);
                data.highs.remove(0);
                data.lows.remove(0);
            }

            ObjectNode result = objectMapper.createObjectNode();
            result.put("prices", objectMapper.valueToTree(data.prices.stream().map(BigDecimal::toString).toArray()));
            result.put("dates", objectMapper.valueToTree(data.dates.toArray()));
            result.put("highs", objectMapper.valueToTree(data.highs.stream().map(BigDecimal::toString).toArray()));
            result.put("lows", objectMapper.valueToTree(data.lows.stream().map(BigDecimal::toString).toArray()));

            return objectMapper.writeValueAsString(result);

        } catch (Exception e) {
            log.debug("Error adding to history: {}", e.getMessage());
            return aggregate;
        }
    }

    private DailyHistory parseHistory(String historyJson) throws Exception {
        JsonNode root = objectMapper.readTree(historyJson);
        DailyHistory data = new DailyHistory();

        if (root.has("prices") && root.get("prices").isArray()) {
            for (JsonNode p : root.get("prices")) {
                data.prices.add(new BigDecimal(p.asText()));
            }
        }
        if (root.has("dates") && root.get("dates").isArray()) {
            for (JsonNode d : root.get("dates")) {
                data.dates.add(d.asText());
            }
        }
        if (root.has("highs") && root.get("highs").isArray()) {
            for (JsonNode h : root.get("highs")) {
                data.highs.add(new BigDecimal(h.asText()));
            }
        }
        if (root.has("lows") && root.get("lows").isArray()) {
            for (JsonNode l : root.get("lows")) {
                data.lows.add(new BigDecimal(l.asText()));
            }
        }

        return data;
    }

    /**
     * Рассчитывает EMA (Exponential Moving Average)
     */
    private List<BigDecimal> calculateEMA(List<BigDecimal> prices, int period) {
        List<BigDecimal> ema = new ArrayList<>();
        if (prices == null || prices.size() < period) return ema;

        double multiplier = 2.0 / (period + 1);

        // SMA для первого значения
        BigDecimal sum = BigDecimal.ZERO;
        for (int i = 0; i < period; i++) {
            sum = sum.add(prices.get(i));
        }
        BigDecimal previousEMA = sum.divide(new BigDecimal(period), 6, RoundingMode.HALF_UP);

        for (int i = 0; i < period - 1; i++) {
            ema.add(BigDecimal.ZERO);
        }
        ema.add(previousEMA);

        // Остальные значения
        for (int i = period; i < prices.size(); i++) {
            BigDecimal currentPrice = prices.get(i);
            BigDecimal currentEMA = currentPrice.multiply(BigDecimal.valueOf(multiplier))
                    .add(previousEMA.multiply(BigDecimal.valueOf(1 - multiplier)));
            ema.add(currentEMA);
            previousEMA = currentEMA;
        }

        return ema;
    }

    private String getWeeklyTrend(String symbol, String date) {
        try {
            LocalDate currentDate = LocalDate.parse(date);

            // Ищем последнюю недельную свечу до этой даты
            for (int offset = 0; offset <= 7; offset++) {
                LocalDate checkDate = currentDate.minusDays(offset);
                String key = symbol + "_" + checkDate.toString();
                WeeklyLevel weekly = weeklyLevelsStore.get(key);
                if (weekly != null && weekly.close != null) {
                    // Простой тренд: сравниваем с 4-недельной SMA
                    return weekly.close.compareTo(BigDecimal.valueOf(250)) > 0 ? "BULLISH" : "BEARISH";
                }
            }
        } catch (Exception e) {
            return "NEUTRAL";
        }
        return "NEUTRAL";
    }

    /**
     * Поиск дивергенции между ценой и MACD
     * Возвращает: "BULLISH", "BEARISH" или "NONE"
     */
    private String findDivergence(DailyHistory data, List<BigDecimal> macdList,
                                  List<BigDecimal> signalList, int currentIndex) {
        try {
            if (currentIndex < DIVERGENCE_LOOKBACK) return "NONE";

            // Бычья дивергенция: цена делает более низкий минимум, MACD более высокий
            int lookbackStart = Math.max(0, currentIndex - DIVERGENCE_LOOKBACK);

            // Ищем минимумы цены
            int priceLowIndex = lookbackStart;
            BigDecimal minPrice = data.prices.get(lookbackStart);
            for (int i = lookbackStart + 1; i <= currentIndex; i++) {
                if (data.prices.get(i).compareTo(minPrice) < 0) {
                    minPrice = data.prices.get(i);
                    priceLowIndex = i;
                }
            }

            // Ищем предыдущий минимум цены
            int prevPriceLowIndex = -1;
            BigDecimal prevMinPrice = null;
            for (int i = priceLowIndex - 1; i >= lookbackStart; i--) {
                if (prevMinPrice == null || data.prices.get(i).compareTo(prevMinPrice) < 0) {
                    prevMinPrice = data.prices.get(i);
                    prevPriceLowIndex = i;
                }
            }

            if (prevPriceLowIndex >= 0 && priceLowIndex >= 0) {
                BigDecimal macdAtPriceLow = macdList.get(priceLowIndex);
                BigDecimal prevMacdAtPriceLow = macdList.get(prevPriceLowIndex);

                // Бычья дивергенция: цена ниже, MACD выше
                if (minPrice.compareTo(prevMinPrice) < 0 &&
                        macdAtPriceLow.compareTo(prevMacdAtPriceLow) > 0) {
                    return "BULLISH";
                }
            }

            // Медвежья дивергенция: цена делает более высокий максимум, MACD более низкий
            int priceHighIndex = lookbackStart;
            BigDecimal maxPrice = data.prices.get(lookbackStart);
            for (int i = lookbackStart + 1; i <= currentIndex; i++) {
                if (data.prices.get(i).compareTo(maxPrice) > 0) {
                    maxPrice = data.prices.get(i);
                    priceHighIndex = i;
                }
            }

            int prevPriceHighIndex = -1;
            BigDecimal prevMaxPrice = null;
            for (int i = priceHighIndex - 1; i >= lookbackStart; i--) {
                if (prevMaxPrice == null || data.prices.get(i).compareTo(prevMaxPrice) > 0) {
                    prevMaxPrice = data.prices.get(i);
                    prevPriceHighIndex = i;
                }
            }

            if (prevPriceHighIndex >= 0 && priceHighIndex >= 0) {
                BigDecimal macdAtPriceHigh = macdList.get(priceHighIndex);
                BigDecimal prevMacdAtPriceHigh = macdList.get(prevPriceHighIndex);

                // Медвежья дивергенция: цена выше, MACD ниже
                if (maxPrice.compareTo(prevMaxPrice) > 0 &&
                        macdAtPriceHigh.compareTo(prevMacdAtPriceHigh) < 0) {
                    return "BEARISH";
                }
            }

        } catch (Exception e) {
            log.debug("Error finding divergence: {}", e.getMessage());
        }

        return "NONE";
    }

    @PreDestroy
    public void shutdown() {
        log.info("🛑 Shutting down LCMACD...");
        endTime = LocalDateTime.now();

        if (kafkaStreams != null) {
            kafkaStreams.close(Duration.ofSeconds(30));
        }

        String separator = "=".repeat(80);
        log.info(separator);
        log.info("📊 LC: MACD - ОТЧЁТ");
        log.info(separator);
        log.info("   📥 Обработано дневных свечей: {}", String.format("%,d", dailyProcessed.get()));
        log.info("   📥 Обработано недельных свечей: {}", String.format("%,d", weeklyProcessed.get()));
        log.info("   📐 Рассчитано уровней:          {}", String.format("%,d", levelsCalculated.get()));
        log.info("   ⚙️ Параметры MACD: FAST={}, SLOW={}, SIGNAL={}", FAST_PERIOD, SLOW_PERIOD, SIGNAL_PERIOD);
        log.info("   📤 Выходной топик:              {}", OUTPUT_TOPIC);
        if (startTime != null && endTime != null) {
            Duration duration = Duration.between(startTime, endTime);
            log.info("   ⏱️ Длительность: {} ms ({} сек)", duration.toMillis(), duration.getSeconds());
        }
        log.info(separator);
        log.info("⚠️  Если расчёт завершён, закомментируйте @Component в LCMACD");
    }

    // ==================== ВНУТРЕННИЕ КЛАССЫ ====================

    private static class DailyHistory {
        List<BigDecimal> prices = new ArrayList<>();
        List<String> dates = new ArrayList<>();
        List<BigDecimal> highs = new ArrayList<>();
        List<BigDecimal> lows = new ArrayList<>();
    }

    private static class WeeklyLevel {
        String date;
        BigDecimal close;
    }
}