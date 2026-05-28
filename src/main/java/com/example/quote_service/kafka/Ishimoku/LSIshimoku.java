// Файл: LSIshimoku.java
// Путь: com.example.quote_service.kafka.Ishimoku.LSIshimoku

package com.example.quote_service.kafka.Ishimoku;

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
import java.time.LocalDateTime;
import java.time.format.DateTimeFormatter;
import java.util.*;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicLong;

/**
 * LSIshimoku - Level Calculator для облака Ишимоку (Ichimoku Kinko Hyo)
 *
 * ВЕРСИЯ 2.0: ДНЕВНОЙ + НЕДЕЛЬНЫЙ АНАЛИЗ
 *
 * ЧТО ДЕЛАЕТ:
 * - Читает дневные свечи из "daily_candles"
 * - Читает недельные свечи из "weekly_candles"
 * - Рассчитывает 5 линий Ишимоку на ДНЕВНЫХ данных (9, 26, 52 дня)
 * - Рассчитывает 5 линий Ишимоку на НЕДЕЛЬНЫХ данных (9, 26, 52 недели)
 * - Комбинирует оба таймфрейма для фильтрации сигналов
 * - Сохраняет результаты в топик "LSIshimoku"
 *
 * КЛАССИЧЕСКАЯ ЛОГИКА (Хосода):
 * - Недельный Ишимоку → определяет ГЛОБАЛЬНЫЙ ТРЕНД
 * - Дневной Ишимоку   → определяет ТОЧКИ ВХОДА
 * - combined_signal: STRONG_BUY = Golden Cross + недельная цена ВЫШЕ облака
 * - combined_signal: STRONG_SELL = Death Cross + недельная цена НИЖЕ облака
 */
//@Component
public class LSIshimoku {

    private static final Logger log = LoggerFactory.getLogger(LSIshimoku.class);

    // ================================================
    // ПАРАМЕТРЫ ИШИМОКУ (классика Хосода)
    // ================================================
    // Дневные параметры
    private static final int TENKAN_DAILY = 9;
    private static final int KIJUN_DAILY = 26;
    private static final int SENKOU_B_DAILY = 52;

    // Недельные параметры (9, 26, 52 НЕДЕЛИ)
    private static final int TENKAN_WEEKLY = 9;
    private static final int KIJUN_WEEKLY = 26;
    private static final int SENKOU_B_WEEKLY = 52;

    private static final int SHIFT = 26;

    // ================================================
    // KAFKA КОНФИГУРАЦИЯ
    // ================================================
    private static final String DAILY_TOPIC = "daily_candles";
    private static final String WEEKLY_TOPIC = "weekly_candles";
    private static final String OUTPUT_TOPIC = "LSIshimoku";

    @Value("${spring.kafka.bootstrap-servers:localhost:9092}")
    private String bootstrapServers;

    private final ObjectMapper objectMapper = new ObjectMapper()
            .registerModule(new JavaTimeModule())
            .disable(SerializationFeature.WRITE_DATES_AS_TIMESTAMPS);

    private KafkaStreams kafkaStreams;

    private final Map<String, WeeklyIchimokuLevel> weeklyLevelsStore = new ConcurrentHashMap<>();

    private LocalDateTime startTime;
    private LocalDateTime endTime;
    private final AtomicLong levelsCalculated = new AtomicLong(0);
    private final AtomicLong dailyProcessed = new AtomicLong(0);

    @PostConstruct
    public void init() {
        startTime = LocalDateTime.now();
        log.info("📊 ========== LC: ИШИМОКУ v2.0 (ДНЕВНОЙ + НЕДЕЛЬНЫЙ) ==========");
        log.info("📅 Started at: {}", startTime.format(DateTimeFormatter.ofPattern("yyyy-MM-dd HH:mm:ss.SSS")));
        log.info("📋 Daily input topic: {}", DAILY_TOPIC);
        log.info("📋 Weekly input topic: {}", WEEKLY_TOPIC);
        log.info("📤 Output topic: {}", OUTPUT_TOPIC);
        log.info("");
        log.info("⚙️ ДНЕВНЫЕ параметры Ишимоку: Tenkan={}, Kijun={}, SenkouB={}", TENKAN_DAILY, KIJUN_DAILY, SENKOU_B_DAILY);
        log.info("⚙️ НЕДЕЛЬНЫЕ параметры Ишимоку: Tenkan={}, Kijun={}, SenkouB={}", TENKAN_WEEKLY, KIJUN_WEEKLY, SENKOU_B_WEEKLY);
        log.info("");
        log.info("📈 Комбинированная логика:");
        log.info("   Недельный Ишимоку → определяет ГЛОБАЛЬНЫЙ ТРЕНД");
        log.info("   Дневной Ишимоку   → определяет ТОЧКИ ВХОДА");
        log.info("   STRONG_BUY  = Golden Cross + недельная цена ВЫШЕ облака");
        log.info("   STRONG_SELL = Death Cross + недельная цена НИЖЕ облака");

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
        String appId = "ls-ishimoku-v2-" + System.currentTimeMillis();
        props.put(StreamsConfig.APPLICATION_ID_CONFIG, appId);
        props.put(StreamsConfig.BOOTSTRAP_SERVERS_CONFIG, bootstrapServers);
        props.put(StreamsConfig.DEFAULT_KEY_SERDE_CLASS_CONFIG, Serdes.String().getClass());
        props.put(StreamsConfig.DEFAULT_VALUE_SERDE_CLASS_CONFIG, Serdes.String().getClass());
        props.put(StreamsConfig.COMMIT_INTERVAL_MS_CONFIG, 5000);
        props.put(StreamsConfig.NUM_STREAM_THREADS_CONFIG, 1);

        StreamsBuilder builder = new StreamsBuilder();

        // ================================================
        // 1. НЕДЕЛЬНЫЙ АНАЛИЗ (глобальный фильтр)
        // ================================================
        KStream<String, String> weeklyStream = builder.stream(WEEKLY_TOPIC,
                Consumed.with(Serdes.String(), Serdes.String()));

        KGroupedStream<String, String> groupedWeekly = weeklyStream
                .selectKey((key, value) -> extractSymbol(value))
                .groupByKey(Grouped.with(Serdes.String(), Serdes.String()));

        KTable<String, String> weeklyHistoryTable = groupedWeekly
                .aggregate(
                        () -> "{\"highs\":[],\"lows\":[],\"closes\":[],\"dates\":[]}",
                        (symbol, weeklyCandle, aggregate) -> addToWeeklyHistory(aggregate, weeklyCandle),
                        Materialized.with(Serdes.String(), Serdes.String())
                );

        weeklyHistoryTable.toStream()
                .foreach((symbol, historyJson) -> {
                    try {
                        WeeklyIchimokuLevel weeklyLevel = calculateWeeklyIchimoku(symbol, historyJson);
                        if (weeklyLevel != null) {
                            weeklyLevelsStore.put(symbol, weeklyLevel);
                            log.debug("📊 Недельный Ишимоку для {}: облако={}, TK={}",
                                    symbol, weeklyLevel.cloudPosition, weeklyLevel.tkCross);
                        }
                    } catch (Exception e) {
                        log.debug("Error calculating weekly Ichimoku for {}: {}", symbol, e.getMessage());
                    }
                });

        // ================================================
        // 2. ДНЕВНОЙ АНАЛИЗ (точки входа + комбинирование)
        // ================================================
        KStream<String, String> dailyStream = builder.stream(DAILY_TOPIC,
                Consumed.with(Serdes.String(), Serdes.String()));

        KGroupedStream<String, String> groupedDaily = dailyStream
                .selectKey((key, value) -> extractSymbol(value))
                .groupByKey(Grouped.with(Serdes.String(), Serdes.String()));

        KTable<String, String> dailyHistoryTable = groupedDaily
                .aggregate(
                        () -> "{\"highs\":[],\"lows\":[],\"closes\":[],\"dates\":[]}",
                        (symbol, dailyCandle, aggregate) -> addToDailyHistory(aggregate, dailyCandle),
                        Materialized.with(Serdes.String(), Serdes.String())
                );

        dailyHistoryTable.toStream()
                .flatMap((symbol, historyJson) -> {
                    List<KeyValue<String, String>> results = new ArrayList<>();
                    try {
                        DailyIchimokuData dailyData = parseDailyHistory(historyJson);

                        if (dailyData.highs.size() >= SENKOU_B_DAILY + SHIFT) {

                            // Рассчитываем дневные линии
                            List<BigDecimal> tenkanList = new ArrayList<>();
                            List<BigDecimal> kijunList = new ArrayList<>();
                            List<BigDecimal> senkouAList = new ArrayList<>();
                            List<BigDecimal> senkouBList = new ArrayList<>();

                            for (int i = 0; i < dailyData.highs.size(); i++) {
                                // Tenkan (9 дней)
                                if (i < TENKAN_DAILY - 1) {
                                    tenkanList.add(BigDecimal.ZERO);
                                } else {
                                    int startIdx = i - TENKAN_DAILY + 1;
                                    BigDecimal maxHigh = dailyData.highs.get(startIdx);
                                    BigDecimal minLow = dailyData.lows.get(startIdx);
                                    for (int j = startIdx + 1; j <= i; j++) {
                                        if (dailyData.highs.get(j).compareTo(maxHigh) > 0) maxHigh = dailyData.highs.get(j);
                                        if (dailyData.lows.get(j).compareTo(minLow) < 0) minLow = dailyData.lows.get(j);
                                    }
                                    tenkanList.add(maxHigh.add(minLow).divide(new BigDecimal(2), 4, RoundingMode.HALF_UP));
                                }

                                // Kijun (26 дней)
                                if (i < KIJUN_DAILY - 1) {
                                    kijunList.add(BigDecimal.ZERO);
                                } else {
                                    int startIdx = i - KIJUN_DAILY + 1;
                                    BigDecimal maxHigh = dailyData.highs.get(startIdx);
                                    BigDecimal minLow = dailyData.lows.get(startIdx);
                                    for (int j = startIdx + 1; j <= i; j++) {
                                        if (dailyData.highs.get(j).compareTo(maxHigh) > 0) maxHigh = dailyData.highs.get(j);
                                        if (dailyData.lows.get(j).compareTo(minLow) < 0) minLow = dailyData.lows.get(j);
                                    }
                                    kijunList.add(maxHigh.add(minLow).divide(new BigDecimal(2), 4, RoundingMode.HALF_UP));
                                }

                                // Senkou A
                                if (i < KIJUN_DAILY - 1) {
                                    senkouAList.add(BigDecimal.ZERO);
                                } else {
                                    senkouAList.add(tenkanList.get(i).add(kijunList.get(i)).divide(new BigDecimal(2), 4, RoundingMode.HALF_UP));
                                }

                                // Senkou B
                                if (i < SENKOU_B_DAILY - 1) {
                                    senkouBList.add(BigDecimal.ZERO);
                                } else {
                                    int startIdx = i - SENKOU_B_DAILY + 1;
                                    BigDecimal maxHigh = dailyData.highs.get(startIdx);
                                    BigDecimal minLow = dailyData.lows.get(startIdx);
                                    for (int j = startIdx + 1; j <= i; j++) {
                                        if (dailyData.highs.get(j).compareTo(maxHigh) > 0) maxHigh = dailyData.highs.get(j);
                                        if (dailyData.lows.get(j).compareTo(minLow) < 0) minLow = dailyData.lows.get(j);
                                    }
                                    senkouBList.add(maxHigh.add(minLow).divide(new BigDecimal(2), 4, RoundingMode.HALF_UP));
                                }
                            }

                            // Получаем недельный уровень для этого символа
                            WeeklyIchimokuLevel weeklyLevel = weeklyLevelsStore.get(symbol);

                            // Для каждого дня сохраняем комбинированные уровни
                            for (int i = SENKOU_B_DAILY; i < dailyData.highs.size(); i++) {
                                if (i >= tenkanList.size() || i >= kijunList.size()) continue;

                                BigDecimal tenkan = tenkanList.get(i);
                                BigDecimal kijun = kijunList.get(i);
                                BigDecimal close = dailyData.closes.get(i);
                                String date = dailyData.dates.get(i);

                                int senkouIdx = i - SHIFT;
                                BigDecimal senkouA = senkouIdx >= 0 && senkouIdx < senkouAList.size()
                                        ? senkouAList.get(senkouIdx) : BigDecimal.ZERO;
                                BigDecimal senkouB = senkouIdx >= 0 && senkouIdx < senkouBList.size()
                                        ? senkouBList.get(senkouIdx) : BigDecimal.ZERO;

                                // Дневное положение облака
                                String dailyCloudPosition = "INSIDE";
                                if (senkouA.compareTo(BigDecimal.ZERO) != 0 && senkouB.compareTo(BigDecimal.ZERO) != 0) {
                                    BigDecimal cloudTop = senkouA.compareTo(senkouB) > 0 ? senkouA : senkouB;
                                    BigDecimal cloudBottom = senkouA.compareTo(senkouB) < 0 ? senkouA : senkouB;
                                    if (close.compareTo(cloudTop) > 0) dailyCloudPosition = "ABOVE";
                                    else if (close.compareTo(cloudBottom) < 0) dailyCloudPosition = "BELOW";
                                }

                                // Дневной TK Cross
                                String dailyTKCross = "NONE";
                                if (i > 0 && i < tenkanList.size() && i < kijunList.size()) {
                                    BigDecimal prevTenkan = tenkanList.get(i - 1);
                                    BigDecimal prevKijun = kijunList.get(i - 1);
                                    BigDecimal currTenkan = tenkanList.get(i);
                                    BigDecimal currKijun = kijunList.get(i);

                                    if (prevTenkan.compareTo(prevKijun) <= 0 && currTenkan.compareTo(currKijun) > 0) {
                                        dailyTKCross = "GOLDEN_CROSS";
                                    } else if (prevTenkan.compareTo(prevKijun) >= 0 && currTenkan.compareTo(currKijun) < 0) {
                                        dailyTKCross = "DEATH_CROSS";
                                    }
                                }

                                // НЕДЕЛЬНЫЕ ДАННЫЕ (глобальный фильтр)
                                String weeklyCloudPosition = "UNKNOWN";
                                String weeklyTKCross = "UNKNOWN";
                                String weeklyTrendFilter = "NEUTRAL";
                                BigDecimal weeklyTenkan = BigDecimal.ZERO;
                                BigDecimal weeklyKijun = BigDecimal.ZERO;
                                BigDecimal weeklySenkouA = BigDecimal.ZERO;
                                BigDecimal weeklySenkouB = BigDecimal.ZERO;

                                if (weeklyLevel != null) {
                                    weeklyTenkan = weeklyLevel.tenkan;
                                    weeklyKijun = weeklyLevel.kijun;
                                    weeklySenkouA = weeklyLevel.senkouA;
                                    weeklySenkouB = weeklyLevel.senkouB;
                                    weeklyCloudPosition = weeklyLevel.cloudPosition;
                                    weeklyTKCross = weeklyLevel.tkCross;

                                    if ("ABOVE".equals(weeklyCloudPosition)) {
                                        weeklyTrendFilter = "ONLY_LONG";
                                    } else if ("BELOW".equals(weeklyCloudPosition)) {
                                        weeklyTrendFilter = "ONLY_SHORT";
                                    } else {
                                        weeklyTrendFilter = "AVOID";
                                    }
                                }

                                // КОМБИНИРОВАННЫЙ СИГНАЛ
                                String combinedSignal = "NONE";
                                if ("GOLDEN_CROSS".equals(dailyTKCross) && "ONLY_LONG".equals(weeklyTrendFilter)) {
                                    combinedSignal = "STRONG_BUY";
                                } else if ("DEATH_CROSS".equals(dailyTKCross) && "ONLY_SHORT".equals(weeklyTrendFilter)) {
                                    combinedSignal = "STRONG_SELL";
                                } else if ("GOLDEN_CROSS".equals(dailyTKCross)) {
                                    combinedSignal = "WEAK_BUY";
                                } else if ("DEATH_CROSS".equals(dailyTKCross)) {
                                    combinedSignal = "WEAK_SELL";
                                }

                                ObjectNode level = objectMapper.createObjectNode();
                                level.put("symbol", symbol);
                                level.put("date", date);

                                // Дневные линии
                                level.put("tenkan", tenkan);
                                level.put("kijun", kijun);
                                level.put("senkou_a", senkouA);
                                level.put("senkou_b", senkouB);
                                level.put("close", close);
                                level.put("daily_cloud_position", dailyCloudPosition);
                                level.put("daily_tk_cross", dailyTKCross);

                                // Недельные линии
                                level.put("weekly_tenkan", weeklyTenkan);
                                level.put("weekly_kijun", weeklyKijun);
                                level.put("weekly_senkou_a", weeklySenkouA);
                                level.put("weekly_senkou_b", weeklySenkouB);
                                level.put("weekly_cloud_position", weeklyCloudPosition);
                                level.put("weekly_tk_cross", weeklyTKCross);
                                level.put("weekly_trend_filter", weeklyTrendFilter);

                                // Комбинированный сигнал
                                level.put("combined_signal", combinedSignal);
                                level.put("tenkan_daily_period", TENKAN_DAILY);
                                level.put("kijun_daily_period", KIJUN_DAILY);
                                level.put("shift", SHIFT);

                                String levelJson = objectMapper.writeValueAsString(level);
                                results.add(KeyValue.pair(symbol, levelJson));
                                levelsCalculated.incrementAndGet();

                                if (levelsCalculated.get() % 1000 == 0) {
                                    log.info("📊 {} [{}]: Дневной TK={}, Недельное облако={}, Сигнал={}",
                                            symbol, date, dailyTKCross, weeklyCloudPosition, combinedSignal);
                                }
                            }
                        }
                    } catch (Exception e) {
                        log.debug("Error processing daily Ichimoku for {}: {}", symbol, e.getMessage());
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
        log.info("🚀 LSIshimoku v2.0 started with ID: {}", appId);
    }

    private String extractSymbol(String candleJson) {
        try {
            JsonNode json = objectMapper.readTree(candleJson);
            return json.has("symbol") ? json.get("symbol").asText() : "UNKNOWN";
        } catch (Exception e) {
            return "UNKNOWN";
        }
    }

    // ==================== НЕДЕЛЬНЫЕ МЕТОДЫ ====================

    private String addToWeeklyHistory(String aggregate, String weeklyCandle) {
        try {
            JsonNode candle = objectMapper.readTree(weeklyCandle);
            String date = candle.has("week_end_date") ? candle.get("week_end_date").asText() : "";
            BigDecimal high = new BigDecimal(candle.get("high").asText());
            BigDecimal low = new BigDecimal(candle.get("low").asText());
            BigDecimal close = new BigDecimal(candle.get("close").asText());

            JsonNode root = objectMapper.readTree(aggregate);
            List<BigDecimal> highs = new ArrayList<>();
            List<BigDecimal> lows = new ArrayList<>();
            List<BigDecimal> closes = new ArrayList<>();
            List<String> dates = new ArrayList<>();

            if (root.has("highs")) {
                for (JsonNode h : root.get("highs")) highs.add(new BigDecimal(h.asText()));
            }
            if (root.has("lows")) {
                for (JsonNode l : root.get("lows")) lows.add(new BigDecimal(l.asText()));
            }
            if (root.has("closes")) {
                for (JsonNode c : root.get("closes")) closes.add(new BigDecimal(c.asText()));
            }
            if (root.has("dates")) {
                for (JsonNode d : root.get("dates")) dates.add(d.asText());
            }

            highs.add(high);
            lows.add(low);
            closes.add(close);
            dates.add(date);

            int maxSize = SENKOU_B_WEEKLY + SHIFT + 10;
            while (dates.size() > maxSize) {
                dates.remove(0);
                highs.remove(0);
                lows.remove(0);
                closes.remove(0);
            }

            ObjectNode result = objectMapper.createObjectNode();
            result.put("highs", objectMapper.valueToTree(highs.stream().map(BigDecimal::toString).toArray()));
            result.put("lows", objectMapper.valueToTree(lows.stream().map(BigDecimal::toString).toArray()));
            result.put("closes", objectMapper.valueToTree(closes.stream().map(BigDecimal::toString).toArray()));
            result.put("dates", objectMapper.valueToTree(dates.toArray()));

            return objectMapper.writeValueAsString(result);
        } catch (Exception e) {
            return aggregate;
        }
    }

    private WeeklyIchimokuLevel calculateWeeklyIchimoku(String symbol, String historyJson) throws Exception {
        JsonNode root = objectMapper.readTree(historyJson);

        List<BigDecimal> highs = new ArrayList<>();
        List<BigDecimal> lows = new ArrayList<>();
        List<BigDecimal> closes = new ArrayList<>();

        for (JsonNode h : root.get("highs")) highs.add(new BigDecimal(h.asText()));
        for (JsonNode l : root.get("lows")) lows.add(new BigDecimal(l.asText()));
        for (JsonNode c : root.get("closes")) closes.add(new BigDecimal(c.asText()));

        if (highs.size() < SENKOU_B_WEEKLY) return null;

        int lastIdx = highs.size() - 1;

        // Tenkan (9 недель)
        BigDecimal tenkan = calculatePricePoint(highs, lows, TENKAN_WEEKLY, lastIdx);

        // Kijun (26 недель)
        BigDecimal kijun = calculatePricePoint(highs, lows, KIJUN_WEEKLY, lastIdx);

        // Senkou A
        BigDecimal senkouA = tenkan.add(kijun).divide(new BigDecimal(2), 4, RoundingMode.HALF_UP);

        // Senkou B (52 недели)
        BigDecimal senkouB = calculatePricePoint(highs, lows, SENKOU_B_WEEKLY, lastIdx);

        BigDecimal close = closes.get(lastIdx);

        // Положение недельной цены относительно облака
        String cloudPosition = "INSIDE";
        if (senkouA.compareTo(BigDecimal.ZERO) != 0 && senkouB.compareTo(BigDecimal.ZERO) != 0) {
            BigDecimal cloudTop = senkouA.compareTo(senkouB) > 0 ? senkouA : senkouB;
            BigDecimal cloudBottom = senkouA.compareTo(senkouB) < 0 ? senkouA : senkouB;
            if (close.compareTo(cloudTop) > 0) cloudPosition = "ABOVE";
            else if (close.compareTo(cloudBottom) < 0) cloudPosition = "BELOW";
        }

        // Недельный TK Cross
        String tkCross = "NONE";
        if (highs.size() >= 2) {
            BigDecimal prevTenkan = calculatePricePoint(highs, lows, TENKAN_WEEKLY, lastIdx - 1);
            BigDecimal prevKijun = calculatePricePoint(highs, lows, KIJUN_WEEKLY, lastIdx - 1);

            if (prevTenkan.compareTo(prevKijun) <= 0 && tenkan.compareTo(kijun) > 0) {
                tkCross = "GOLDEN_CROSS";
            } else if (prevTenkan.compareTo(prevKijun) >= 0 && tenkan.compareTo(kijun) < 0) {
                tkCross = "DEATH_CROSS";
            }
        }

        WeeklyIchimokuLevel level = new WeeklyIchimokuLevel();
        level.tenkan = tenkan;
        level.kijun = kijun;
        level.senkouA = senkouA;
        level.senkouB = senkouB;
        level.cloudPosition = cloudPosition;
        level.tkCross = tkCross;

        return level;
    }

    private BigDecimal calculatePricePoint(List<BigDecimal> highs, List<BigDecimal> lows, int period, int index) {
        int startIdx = index - period + 1;
        BigDecimal maxHigh = highs.get(startIdx);
        BigDecimal minLow = lows.get(startIdx);

        for (int j = startIdx + 1; j <= index; j++) {
            if (highs.get(j).compareTo(maxHigh) > 0) maxHigh = highs.get(j);
            if (lows.get(j).compareTo(minLow) < 0) minLow = lows.get(j);
        }

        return maxHigh.add(minLow).divide(new BigDecimal(2), 4, RoundingMode.HALF_UP);
    }

    // ==================== ДНЕВНЫЕ МЕТОДЫ ====================

    private String addToDailyHistory(String aggregate, String dailyCandle) {
        try {
            JsonNode candle = objectMapper.readTree(dailyCandle);
            String date = candle.has("date") ? candle.get("date").asText() : "";
            BigDecimal high = new BigDecimal(candle.get("high").asText());
            BigDecimal low = new BigDecimal(candle.get("low").asText());
            BigDecimal close = new BigDecimal(candle.get("close").asText());

            DailyIchimokuData data = parseDailyHistory(aggregate);
            data.dates.add(date);
            data.highs.add(high);
            data.lows.add(low);
            data.closes.add(close);

            int maxSize = SENKOU_B_DAILY + SHIFT + 50;
            while (data.dates.size() > maxSize) {
                data.dates.remove(0);
                data.highs.remove(0);
                data.lows.remove(0);
                data.closes.remove(0);
            }

            ObjectNode result = objectMapper.createObjectNode();
            result.put("highs", objectMapper.valueToTree(data.highs.stream().map(BigDecimal::toString).toArray()));
            result.put("lows", objectMapper.valueToTree(data.lows.stream().map(BigDecimal::toString).toArray()));
            result.put("closes", objectMapper.valueToTree(data.closes.stream().map(BigDecimal::toString).toArray()));
            result.put("dates", objectMapper.valueToTree(data.dates.toArray()));

            return objectMapper.writeValueAsString(result);

        } catch (Exception e) {
            return aggregate;
        }
    }

    private DailyIchimokuData parseDailyHistory(String historyJson) throws Exception {
        JsonNode root = objectMapper.readTree(historyJson);
        DailyIchimokuData data = new DailyIchimokuData();

        if (root.has("highs") && root.get("highs").isArray()) {
            for (JsonNode h : root.get("highs")) data.highs.add(new BigDecimal(h.asText()));
        }
        if (root.has("lows") && root.get("lows").isArray()) {
            for (JsonNode l : root.get("lows")) data.lows.add(new BigDecimal(l.asText()));
        }
        if (root.has("closes") && root.get("closes").isArray()) {
            for (JsonNode c : root.get("closes")) data.closes.add(new BigDecimal(c.asText()));
        }
        if (root.has("dates") && root.get("dates").isArray()) {
            for (JsonNode d : root.get("dates")) data.dates.add(d.asText());
        }

        return data;
    }

    @PreDestroy
    public void shutdown() {
        log.info("🛑 Shutting down LSIshimoku v2.0...");
        endTime = LocalDateTime.now();

        if (kafkaStreams != null) {
            kafkaStreams.close(Duration.ofSeconds(30));
        }

        String separator = "=".repeat(80);
        log.info(separator);
        log.info("📊 LC: ИШИМОКУ v2.0 - ОТЧЁТ");
        log.info(separator);
        log.info("   📥 Обработано дневных свечей: {}", String.format("%,d", dailyProcessed.get()));
        log.info("   📐 Рассчитано уровней:          {}", String.format("%,d", levelsCalculated.get()));
        log.info("   ⚙️ Дневные параметры: Tenkan={}, Kijun={}, SenkouB={}", TENKAN_DAILY, KIJUN_DAILY, SENKOU_B_DAILY);
        log.info("   ⚙️ Недельные параметры: Tenkan={}, Kijun={}, SenkouB={}", TENKAN_WEEKLY, KIJUN_WEEKLY, SENKOU_B_WEEKLY);
        log.info("   📤 Выходной топик:              {}", OUTPUT_TOPIC);
        if (startTime != null && endTime != null) {
            Duration duration = Duration.between(startTime, endTime);
            log.info("   ⏱️ Длительность: {} ms ({} сек)", duration.toMillis(), duration.getSeconds());
        }
        log.info(separator);
        log.info("⚠️  Если расчёт завершён, закомментируйте @Component в LSIshimoku");
    }

    // ==================== ВНУТРЕННИЕ КЛАССЫ ====================

    private static class DailyIchimokuData {
        List<BigDecimal> highs = new ArrayList<>();
        List<BigDecimal> lows = new ArrayList<>();
        List<BigDecimal> closes = new ArrayList<>();
        List<String> dates = new ArrayList<>();
    }

    private static class WeeklyIchimokuLevel {
        BigDecimal tenkan = BigDecimal.ZERO;
        BigDecimal kijun = BigDecimal.ZERO;
        BigDecimal senkouA = BigDecimal.ZERO;
        BigDecimal senkouB = BigDecimal.ZERO;
        String cloudPosition = "UNKNOWN";
        String tkCross = "NONE";
    }
}