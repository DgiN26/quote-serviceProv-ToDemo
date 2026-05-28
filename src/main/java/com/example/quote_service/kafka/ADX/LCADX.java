// Файл: LCADX.java
// Путь: com.example.quote_service.kafka.ADX.LCADX

package com.example.quote_service.kafka.ADX;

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
 * LCADX - Level Calculator для индекса направленного движения (ADX/DMI)
 *
 * ВЕРСИЯ 2.0: ДНЕВНОЙ + НЕДЕЛЬНЫЙ АНАЛИЗ
 *
 * ЧТО ДЕЛАЕТ:
 * - Читает дневные свечи из "daily_candles"
 * - Читает недельные свечи из "weekly_candles"
 * - Рассчитывает +DM, -DM, TR, +DI, -DI, ADX на ДНЕВНЫХ данных (14 дней)
 * - Рассчитывает +DM, -DM, TR, +DI, -DI, ADX на НЕДЕЛЬНЫХ данных (14 недель)
 * - Комбинирует оба таймфрейма для фильтрации сигналов
 * - Сохраняет результаты в топик "LCADX"
 *
 * КЛАССИЧЕСКАЯ ЛОГИКА (Уайлдер/Мерфи):
 * - Недельный ADX > 25 → сильный глобальный тренд
 * - Дневной ADX > 25 → можно входить
 * - Недельный +DI > -DI → глобальный тренд вверх → только LONG
 * - Недельный -DI > +DI → глобальный тренд вниз → только SHORT
 */
//@Component  // РАСКОММЕНТИРУЙ ДЛЯ ОДНОКРАТНОГО РАСЧЁТА!
public class LCADX {

    private static final Logger log = LoggerFactory.getLogger(LCADX.class);

    // ================================================
    // ПАРАМЕТРЫ ADX (классика Уайлдера)
    // ================================================
    private static final int ADX_PERIOD = 14;           // Период для расчёта ADX, +DI, -DI
    private static final double TREND_STRONG = 25.0;    // Уровень сильного тренда
    private static final double TREND_WEAK = 20.0;      // Уровень слабого тренда (боковик)
    private static final int MIN_HISTORY = 30;          // Минимальная история для расчёта

    // ================================================
    // KAFKA КОНФИГУРАЦИЯ
    // ================================================
    private static final String DAILY_TOPIC = "daily_candles";
    private static final String WEEKLY_TOPIC = "weekly_candles";
    private static final String OUTPUT_TOPIC = "LCADX";

    @Value("${spring.kafka.bootstrap-servers:localhost:9092}")
    private String bootstrapServers;

    private final ObjectMapper objectMapper = new ObjectMapper()
            .registerModule(new JavaTimeModule())
            .disable(SerializationFeature.WRITE_DATES_AS_TIMESTAMPS);

    private KafkaStreams kafkaStreams;

    // Хранилище дневной истории для каждого символа
    private final Map<String, ADXDailyHistory> dailyHistoryStore = new ConcurrentHashMap<>();

    // Хранилище недельных уровней ADX для каждого символа
    private final Map<String, ADXWeeklyLevel> weeklyLevelsStore = new ConcurrentHashMap<>();

    private LocalDateTime startTime;
    private LocalDateTime endTime;
    private final AtomicLong levelsCalculated = new AtomicLong(0);
    private final AtomicLong dailyProcessed = new AtomicLong(0);
    private final AtomicLong weeklyProcessed = new AtomicLong(0);

    @PostConstruct
    public void init() {
        startTime = LocalDateTime.now();
        log.info("📊 ========== LC: ADX v2.0 (ДНЕВНОЙ + НЕДЕЛЬНЫЙ) ==========");
        log.info("📅 Started at: {}", startTime.format(DateTimeFormatter.ofPattern("yyyy-MM-dd HH:mm:ss.SSS")));
        log.info("📋 Daily input topic: {}", DAILY_TOPIC);
        log.info("📋 Weekly input topic: {}", WEEKLY_TOPIC);
        log.info("📤 Output topic: {}", OUTPUT_TOPIC);
        log.info("⚙️ Параметры ADX: PERIOD={} дней / {} недель", ADX_PERIOD, ADX_PERIOD);
        log.info("");
        log.info("📈 Комбинированная логика ADX (по Уайлдеру/Мерфи):");
        log.info("   Недельный ADX > {} → сильный глобальный тренд", TREND_STRONG);
        log.info("   Дневной ADX > {} → можно входить", TREND_STRONG);
        log.info("   Недельный +DI > -DI → глобальный тренд ВВЕРХ → только LONG");
        log.info("   Недельный -DI > +DI → глобальный тренд ВНИЗ → только SHORT");
        log.info("");
        log.info("⚠️  Недельный ADX и DI являются ФИЛЬТРОМ для дневных сигналов!");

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
        String appId = "lc-adx-v2-" + System.currentTimeMillis();
        props.put(StreamsConfig.APPLICATION_ID_CONFIG, appId);
        props.put(StreamsConfig.BOOTSTRAP_SERVERS_CONFIG, bootstrapServers);
        props.put(StreamsConfig.DEFAULT_KEY_SERDE_CLASS_CONFIG, Serdes.String().getClass());
        props.put(StreamsConfig.DEFAULT_VALUE_SERDE_CLASS_CONFIG, Serdes.String().getClass());
        props.put(StreamsConfig.COMMIT_INTERVAL_MS_CONFIG, 5000);
        props.put(StreamsConfig.NUM_STREAM_THREADS_CONFIG, 1);

        StreamsBuilder builder = new StreamsBuilder();

        // ================================================
        // 1. НЕДЕЛЬНЫЙ АНАЛИЗ ADX (глобальный тренд/фильтр)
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

        // Рассчитываем недельный ADX и сохраняем в store
        weeklyHistoryTable.toStream()
                .foreach((symbol, historyJson) -> {
                    try {
                        ADXWeeklyLevel weeklyLevel = calculateWeeklyADX(symbol, historyJson);
                        if (weeklyLevel != null) {
                            weeklyLevelsStore.put(symbol, weeklyLevel);
                            weeklyProcessed.incrementAndGet();
                        }
                    } catch (Exception e) {
                        log.debug("Error calculating weekly ADX for {}: {}", symbol, e.getMessage());
                    }
                });

        // ================================================
        // 2. ДНЕВНОЙ АНАЛИЗ ADX (сигналы для входа)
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
                        ADXDailyHistory dailyData = parseDailyHistory(historyJson);

                        if (dailyData.highs.size() >= MIN_HISTORY) {

                            // 1. Рассчитываем дневной ADX
                            DailyADXResult dailyResult = calculateDailyADX(dailyData);

                            // 2. Получаем недельный ADX для этого символа (фильтр)
                            ADXWeeklyLevel weeklyLevel = weeklyLevelsStore.get(symbol);

                            // 3. Для каждого дня сохраняем комбинированные уровни
                            for (int i = ADX_PERIOD; i < dailyData.highs.size(); i++) {
                                if (i >= dailyResult.plusDIList.size() ||
                                        i >= dailyResult.minusDIList.size() ||
                                        i >= dailyResult.adxList.size()) continue;

                                BigDecimal plusDI = dailyResult.plusDIList.get(i);
                                BigDecimal minusDI = dailyResult.minusDIList.get(i);
                                BigDecimal adx = dailyResult.adxList.get(i);
                                BigDecimal close = dailyData.closes.get(i);
                                String date = dailyData.dates.get(i);

                                // 4. Дневные сигналы
                                String dailyDirection = "NEUTRAL";
                                if (plusDI.compareTo(minusDI) > 0) dailyDirection = "BULLISH";
                                else if (minusDI.compareTo(plusDI) > 0) dailyDirection = "BEARISH";

                                String dailyStrength = "NEUTRAL";
                                if (adx.compareTo(BigDecimal.valueOf(TREND_STRONG)) > 0) dailyStrength = "STRONG";
                                else if (adx.compareTo(BigDecimal.valueOf(TREND_WEAK)) < 0) dailyStrength = "WEAK";

                                // 5. НЕДЕЛЬНЫЕ ДАННЫЕ (глобальный фильтр)
                                String weeklyRecommendation = "NEUTRAL";
                                String weeklyDirection = "NEUTRAL";
                                String weeklyStrength = "NEUTRAL";
                                BigDecimal weeklyADX = BigDecimal.ZERO;
                                BigDecimal weeklyPlusDI = BigDecimal.ZERO;
                                BigDecimal weeklyMinusDI = BigDecimal.ZERO;
                                boolean globalTrendUp = false;
                                boolean globalTrendDown = false;

                                if (weeklyLevel != null) {
                                    weeklyADX = weeklyLevel.adx;
                                    weeklyPlusDI = weeklyLevel.plusDI;
                                    weeklyMinusDI = weeklyLevel.minusDI;
                                    weeklyDirection = weeklyLevel.direction;
                                    weeklyStrength = weeklyLevel.strength;
                                    weeklyRecommendation = weeklyLevel.recommendation;

                                    globalTrendUp = weeklyLevel.plusDI.compareTo(weeklyLevel.minusDI) > 0 &&
                                            weeklyLevel.adx.compareTo(BigDecimal.valueOf(TREND_STRONG)) > 0;
                                    globalTrendDown = weeklyLevel.minusDI.compareTo(weeklyLevel.plusDI) > 0 &&
                                            weeklyLevel.adx.compareTo(BigDecimal.valueOf(TREND_STRONG)) > 0;
                                }

                                // 6. Комбинированный сигнал
                                String combinedSignal = "NONE";
                                boolean canLong = false;
                                boolean canShort = false;

                                // Проверяем глобальный фильтр
                                if (weeklyLevel == null) {
                                    // Если нет недельных данных, используем только дневные
                                    canLong = dailyStrength.equals("STRONG") && dailyDirection.equals("BULLISH");
                                    canShort = dailyStrength.equals("STRONG") && dailyDirection.equals("BEARISH");
                                    if (canLong) combinedSignal = "BUY_ONLY_DAILY";
                                    if (canShort) combinedSignal = "SELL_ONLY_DAILY";
                                } else {
                                    // Недельный фильтр активен
                                    if (globalTrendUp && dailyStrength.equals("STRONG") && dailyDirection.equals("BULLISH")) {
                                        canLong = true;
                                        combinedSignal = "STRONG_BUY";
                                    } else if (globalTrendDown && dailyStrength.equals("STRONG") && dailyDirection.equals("BEARISH")) {
                                        canShort = true;
                                        combinedSignal = "STRONG_SELL";
                                    } else if (dailyStrength.equals("STRONG")) {
                                        if (dailyDirection.equals("BULLISH")) combinedSignal = "BUY_WITH_WARNING";
                                        else if (dailyDirection.equals("BEARISH")) combinedSignal = "SELL_WITH_WARNING";
                                    } else {
                                        combinedSignal = "AVOID";
                                    }
                                }

                                ObjectNode level = objectMapper.createObjectNode();
                                level.put("symbol", symbol);
                                level.put("date", date);

                                // Дневные показатели
                                level.put("daily_plus_di", plusDI);
                                level.put("daily_minus_di", minusDI);
                                level.put("daily_adx", adx);
                                level.put("daily_direction", dailyDirection);
                                level.put("daily_strength", dailyStrength);

                                // Недельные показатели (глобальный фильтр)
                                level.put("weekly_plus_di", weeklyPlusDI);
                                level.put("weekly_minus_di", weeklyMinusDI);
                                level.put("weekly_adx", weeklyADX);
                                level.put("weekly_direction", weeklyDirection);
                                level.put("weekly_strength", weeklyStrength);
                                level.put("weekly_recommendation", weeklyRecommendation);

                                // Комбинированный сигнал
                                level.put("combined_signal", combinedSignal);
                                level.put("can_long", canLong);
                                level.put("can_short", canShort);
                                level.put("close", close);
                                level.put("adx_period", ADX_PERIOD);
                                level.put("trend_strong", TREND_STRONG);
                                level.put("trend_weak", TREND_WEAK);

                                String levelJson = objectMapper.writeValueAsString(level);
                                results.add(KeyValue.pair(symbol, levelJson));
                                levelsCalculated.incrementAndGet();

                                if (levelsCalculated.get() % 1000 == 0) {
                                    log.info("📊 {} [{}]: Дневной ADX={}, Недельный ADX={}, Сигнал={}",
                                            symbol, date,
                                            adx.setScale(2, RoundingMode.HALF_UP),
                                            weeklyADX.setScale(2, RoundingMode.HALF_UP),
                                            combinedSignal);
                                }
                            }
                        }
                    } catch (Exception e) {
                        log.debug("Error processing daily ADX for {}: {}", symbol, e.getMessage());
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
        log.info("🚀 LCADX v2.0 started with ID: {}", appId);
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

            int maxSize = ADX_PERIOD * 4;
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

    private ADXWeeklyLevel calculateWeeklyADX(String symbol, String historyJson) throws Exception {
        JsonNode root = objectMapper.readTree(historyJson);

        List<BigDecimal> highs = new ArrayList<>();
        List<BigDecimal> lows = new ArrayList<>();
        List<BigDecimal> closes = new ArrayList<>();

        for (JsonNode h : root.get("highs")) highs.add(new BigDecimal(h.asText()));
        for (JsonNode l : root.get("lows")) lows.add(new BigDecimal(l.asText()));
        for (JsonNode c : root.get("closes")) closes.add(new BigDecimal(c.asText()));

        if (highs.size() < ADX_PERIOD + 1) return null;

        // ===== Расчёт +DM, -DM, TR для недельных данных =====
        List<BigDecimal> plusDMList = new ArrayList<>();
        List<BigDecimal> minusDMList = new ArrayList<>();
        List<BigDecimal> trList = new ArrayList<>();

        for (int i = 1; i < highs.size(); i++) {
            BigDecimal high = highs.get(i);
            BigDecimal low = lows.get(i);
            BigDecimal prevHigh = highs.get(i - 1);
            BigDecimal prevLow = lows.get(i - 1);
            BigDecimal prevClose = closes.get(i - 1);

            // +DM = текущий high - предыдущий high (если положительно и больше -DM)
            BigDecimal plusDM = high.subtract(prevHigh);
            BigDecimal minusDM = prevLow.subtract(low);

            if (plusDM.compareTo(minusDM) > 0 && plusDM.compareTo(BigDecimal.ZERO) > 0) {
                minusDM = BigDecimal.ZERO;
            } else if (minusDM.compareTo(plusDM) > 0 && minusDM.compareTo(BigDecimal.ZERO) > 0) {
                plusDM = BigDecimal.ZERO;
            } else {
                plusDM = BigDecimal.ZERO;
                minusDM = BigDecimal.ZERO;
            }

            plusDMList.add(plusDM);
            minusDMList.add(minusDM);

            // True Range
            BigDecimal method1 = high.subtract(low);
            BigDecimal method2 = high.subtract(prevClose).abs();
            BigDecimal method3 = low.subtract(prevClose).abs();
            BigDecimal tr = method1.max(method2).max(method3);
            trList.add(tr);
        }

        // ===== Сглаживание (метод Уайлдера) =====
        List<BigDecimal> smoothedPlusDM = wilderSmooth(plusDMList, ADX_PERIOD);
        List<BigDecimal> smoothedMinusDM = wilderSmooth(minusDMList, ADX_PERIOD);
        List<BigDecimal> smoothedTR = wilderSmooth(trList, ADX_PERIOD);

        if (smoothedPlusDM.size() < ADX_PERIOD) return null;

        // ===== Расчёт +DI, -DI, ADX =====
        List<BigDecimal> plusDIList = new ArrayList<>();
        List<BigDecimal> minusDIList = new ArrayList<>();
        List<BigDecimal> dxList = new ArrayList<>();

        for (int i = 0; i < smoothedPlusDM.size(); i++) {
            BigDecimal tr = smoothedTR.get(i);
            if (tr.compareTo(BigDecimal.ZERO) == 0) continue;

            BigDecimal plusDI = smoothedPlusDM.get(i).divide(tr, 4, RoundingMode.HALF_UP).multiply(BigDecimal.valueOf(100));
            BigDecimal minusDI = smoothedMinusDM.get(i).divide(tr, 4, RoundingMode.HALF_UP).multiply(BigDecimal.valueOf(100));

            plusDIList.add(plusDI);
            minusDIList.add(minusDI);

            BigDecimal diDiff = plusDI.subtract(minusDI).abs();
            BigDecimal diSum = plusDI.add(minusDI);
            BigDecimal dx = BigDecimal.ZERO;
            if (diSum.compareTo(BigDecimal.ZERO) != 0) {
                dx = diDiff.divide(diSum, 4, RoundingMode.HALF_UP).multiply(BigDecimal.valueOf(100));
            }
            dxList.add(dx);
        }

        // ADX = EMA от DX
        List<BigDecimal> adxList = ema(dxList, ADX_PERIOD);

        if (adxList.isEmpty()) return null;

        BigDecimal lastPlusDI = plusDIList.get(plusDIList.size() - 1);
        BigDecimal lastMinusDI = minusDIList.get(minusDIList.size() - 1);
        BigDecimal lastADX = adxList.get(adxList.size() - 1);

        String direction = "NEUTRAL";
        if (lastPlusDI.compareTo(lastMinusDI) > 0) direction = "BULLISH";
        else if (lastMinusDI.compareTo(lastPlusDI) > 0) direction = "BEARISH";

        String strength = "NEUTRAL";
        if (lastADX.compareTo(BigDecimal.valueOf(TREND_STRONG)) > 0) strength = "STRONG";
        else if (lastADX.compareTo(BigDecimal.valueOf(TREND_WEAK)) < 0) strength = "WEAK";

        String recommendation = "AVOID";
        if (lastADX.compareTo(BigDecimal.valueOf(TREND_STRONG)) > 0) {
            if (lastPlusDI.compareTo(lastMinusDI) > 0) recommendation = "ONLY_LONG";
            else if (lastMinusDI.compareTo(lastPlusDI) > 0) recommendation = "ONLY_SHORT";
        } else {
            recommendation = "AVOID_TRENDING";
        }

        ADXWeeklyLevel level = new ADXWeeklyLevel();
        level.plusDI = lastPlusDI;
        level.minusDI = lastMinusDI;
        level.adx = lastADX;
        level.direction = direction;
        level.strength = strength;
        level.recommendation = recommendation;

        return level;
    }

    // ==================== ДНЕВНЫЕ МЕТОДЫ ====================

    private String addToDailyHistory(String aggregate, String dailyCandle) {
        try {
            JsonNode candle = objectMapper.readTree(dailyCandle);
            String date = candle.has("date") ? candle.get("date").asText() : "";
            BigDecimal high = new BigDecimal(candle.get("high").asText());
            BigDecimal low = new BigDecimal(candle.get("low").asText());
            BigDecimal close = new BigDecimal(candle.get("close").asText());

            ADXDailyHistory data = parseDailyHistory(aggregate);
            data.dates.add(date);
            data.highs.add(high);
            data.lows.add(low);
            data.closes.add(close);

            int maxSize = ADX_PERIOD * 4;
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

    private ADXDailyHistory parseDailyHistory(String historyJson) throws Exception {
        JsonNode root = objectMapper.readTree(historyJson);
        ADXDailyHistory data = new ADXDailyHistory();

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

    private DailyADXResult calculateDailyADX(ADXDailyHistory data) {
        DailyADXResult result = new DailyADXResult();

        List<BigDecimal> plusDMList = new ArrayList<>();
        List<BigDecimal> minusDMList = new ArrayList<>();
        List<BigDecimal> trList = new ArrayList<>();

        for (int i = 1; i < data.highs.size(); i++) {
            BigDecimal high = data.highs.get(i);
            BigDecimal low = data.lows.get(i);
            BigDecimal prevHigh = data.highs.get(i - 1);
            BigDecimal prevLow = data.lows.get(i - 1);
            BigDecimal prevClose = data.closes.get(i - 1);

            BigDecimal plusDM = high.subtract(prevHigh);
            BigDecimal minusDM = prevLow.subtract(low);

            if (plusDM.compareTo(minusDM) > 0 && plusDM.compareTo(BigDecimal.ZERO) > 0) {
                minusDM = BigDecimal.ZERO;
            } else if (minusDM.compareTo(plusDM) > 0 && minusDM.compareTo(BigDecimal.ZERO) > 0) {
                plusDM = BigDecimal.ZERO;
            } else {
                plusDM = BigDecimal.ZERO;
                minusDM = BigDecimal.ZERO;
            }

            plusDMList.add(plusDM);
            minusDMList.add(minusDM);

            BigDecimal method1 = high.subtract(low);
            BigDecimal method2 = high.subtract(prevClose).abs();
            BigDecimal method3 = low.subtract(prevClose).abs();
            BigDecimal tr = method1.max(method2).max(method3);
            trList.add(tr);
        }

        List<BigDecimal> smoothedPlusDM = wilderSmooth(plusDMList, ADX_PERIOD);
        List<BigDecimal> smoothedMinusDM = wilderSmooth(minusDMList, ADX_PERIOD);
        List<BigDecimal> smoothedTR = wilderSmooth(trList, ADX_PERIOD);

        // Заполняем нулями для первых ADX_PERIOD дней
        for (int i = 0; i < ADX_PERIOD; i++) {
            result.plusDIList.add(BigDecimal.ZERO);
            result.minusDIList.add(BigDecimal.ZERO);
            result.adxList.add(BigDecimal.ZERO);
        }

        for (int i = 0; i < smoothedPlusDM.size(); i++) {
            if (i >= smoothedTR.size()) break;
            BigDecimal tr = smoothedTR.get(i);
            if (tr.compareTo(BigDecimal.ZERO) == 0) continue;

            BigDecimal plusDI = smoothedPlusDM.get(i).divide(tr, 4, RoundingMode.HALF_UP).multiply(BigDecimal.valueOf(100));
            BigDecimal minusDI = smoothedMinusDM.get(i).divide(tr, 4, RoundingMode.HALF_UP).multiply(BigDecimal.valueOf(100));

            result.plusDIList.add(plusDI);
            result.minusDIList.add(minusDI);
        }

        // Рассчитываем DX и ADX
        List<BigDecimal> dxList = new ArrayList<>();
        for (int i = 0; i < result.plusDIList.size(); i++) {
            if (i >= result.minusDIList.size()) break;
            BigDecimal plusDI = result.plusDIList.get(i);
            BigDecimal minusDI = result.minusDIList.get(i);

            if (plusDI.compareTo(BigDecimal.ZERO) == 0 && minusDI.compareTo(BigDecimal.ZERO) == 0) {
                dxList.add(BigDecimal.ZERO);
                continue;
            }

            BigDecimal diDiff = plusDI.subtract(minusDI).abs();
            BigDecimal diSum = plusDI.add(minusDI);
            BigDecimal dx = BigDecimal.ZERO;
            if (diSum.compareTo(BigDecimal.ZERO) != 0) {
                dx = diDiff.divide(diSum, 4, RoundingMode.HALF_UP).multiply(BigDecimal.valueOf(100));
            }
            dxList.add(dx);
        }

        // Выравниваем размеры
        while (dxList.size() < result.plusDIList.size()) {
            dxList.add(BigDecimal.ZERO);
        }

        List<BigDecimal> adxList = ema(dxList, ADX_PERIOD);

        while (adxList.size() < result.plusDIList.size()) {
            adxList.add(0, BigDecimal.ZERO);
        }

        result.adxList = adxList;

        return result;
    }

    /**
     * Сглаживание по методу Уайлдера
     */
    private List<BigDecimal> wilderSmooth(List<BigDecimal> values, int period) {
        List<BigDecimal> smoothed = new ArrayList<>();
        if (values.size() < period) return smoothed;

        BigDecimal sum = BigDecimal.ZERO;
        for (int i = 0; i < period; i++) {
            sum = sum.add(values.get(i));
        }
        BigDecimal prevSmoothed = sum.divide(new BigDecimal(period), 4, RoundingMode.HALF_UP);
        smoothed.add(prevSmoothed);

        for (int i = period; i < values.size(); i++) {
            BigDecimal current = prevSmoothed.multiply(new BigDecimal(period - 1))
                    .add(values.get(i))
                    .divide(new BigDecimal(period), 4, RoundingMode.HALF_UP);
            smoothed.add(current);
            prevSmoothed = current;
        }

        return smoothed;
    }

    /**
     * EMA (Exponential Moving Average)
     */
    private List<BigDecimal> ema(List<BigDecimal> values, int period) {
        List<BigDecimal> ema = new ArrayList<>();
        if (values.size() < period) return ema;

        double multiplier = 2.0 / (period + 1);

        BigDecimal sum = BigDecimal.ZERO;
        for (int i = 0; i < period; i++) {
            sum = sum.add(values.get(i));
        }
        BigDecimal previousEMA = sum.divide(new BigDecimal(period), 4, RoundingMode.HALF_UP);

        for (int i = 0; i < period - 1; i++) {
            ema.add(BigDecimal.ZERO);
        }
        ema.add(previousEMA);

        for (int i = period; i < values.size(); i++) {
            BigDecimal currentValue = values.get(i);
            BigDecimal currentEMA = currentValue.multiply(BigDecimal.valueOf(multiplier))
                    .add(previousEMA.multiply(BigDecimal.valueOf(1 - multiplier)));
            ema.add(currentEMA);
            previousEMA = currentEMA;
        }

        return ema;
    }

    @PreDestroy
    public void shutdown() {
        log.info("🛑 Shutting down LCADX v2.0...");
        endTime = LocalDateTime.now();

        if (kafkaStreams != null) {
            kafkaStreams.close(Duration.ofSeconds(30));
        }

        String separator = "=".repeat(80);
        log.info(separator);
        log.info("📊 LC: ADX v2.0 - ОТЧЁТ");
        log.info(separator);
        log.info("   📥 Обработано дневных свечей: {}", String.format("%,d", dailyProcessed.get()));
        log.info("   📥 Обработано недельных свечей: {}", String.format("%,d", weeklyProcessed.get()));
        log.info("   📐 Рассчитано уровней:          {}", String.format("%,d", levelsCalculated.get()));
        log.info("   ⚙️ Параметры ADX: PERIOD={} дней/недель", ADX_PERIOD);
        log.info("   📤 Выходной топик:              {}", OUTPUT_TOPIC);
        if (startTime != null && endTime != null) {
            Duration duration = Duration.between(startTime, endTime);
            log.info("   ⏱️ Длительность: {} ms ({} сек)", duration.toMillis(), duration.getSeconds());
        }
        log.info(separator);
        log.info("⚠️  Если расчёт завершён, закомментируйте @Component в LCADX");
    }

    // ==================== ВНУТРЕННИЕ КЛАССЫ ====================

    private static class ADXDailyHistory {
        List<BigDecimal> highs = new ArrayList<>();
        List<BigDecimal> lows = new ArrayList<>();
        List<BigDecimal> closes = new ArrayList<>();
        List<String> dates = new ArrayList<>();
    }

    private static class DailyADXResult {
        List<BigDecimal> plusDIList = new ArrayList<>();
        List<BigDecimal> minusDIList = new ArrayList<>();
        List<BigDecimal> adxList = new ArrayList<>();
    }

    private static class ADXWeeklyLevel {
        BigDecimal plusDI = BigDecimal.ZERO;
        BigDecimal minusDI = BigDecimal.ZERO;
        BigDecimal adx = BigDecimal.ZERO;
        String direction = "NEUTRAL";
        String strength = "NEUTRAL";
        String recommendation = "AVOID";
    }
}