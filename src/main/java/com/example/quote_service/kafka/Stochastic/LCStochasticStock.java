// Файл: LCStochastic.java
// Путь: com.example.quote_service.kafka.Stochastic.LCStochastic

package com.example.quote_service.kafka.Stochastic;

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
 * LCStochastic - Level Calculator для Стохастического осциллятора (Stochastic Oscillator)
 *
 * ЧТО ДЕЛАЕТ:
 * - Читает дневные свечи из "daily_candles"
 * - Рассчитывает %K (быстрая линия) по формуле Уильямса/Лейна
 * - Рассчитывает %D (медленная линия) - сглаженная %K
 * - Определяет зоны: oversold (<20), overbought (>80)
 * - Ищет бычьи и медвежьи дивергенции между ценой и %D
 * - Сохраняет результаты в топик "LCStochastic"
 *
 * КЛАССИЧЕСКИЕ ПАРАМЕТРЫ (по Мерфи/Лейну):
 * - %K_PERIOD = 14 (период для расчёта %K)
 * - %D_PERIOD = 3 (период сглаживания для %D)
 * - SLOW_PERCENT = 3 (замедление для медленного стохастика)
 * - OVERSOLD = 20
 * - OVERBOUGHT = 80
 */
//@Component  // РАСКОММЕНТИРУЙ ДЛЯ ОДНОКРАТНОГО РАСЧЁТА!
public class LCStochasticStock {

    private static final Logger log = LoggerFactory.getLogger(LCStochastic.class);

    // ================================================
    // ПАРАМЕТРЫ СТОХАСТИКА (классика Лейна/Мерфи)
    // ================================================
    private static final int K_PERIOD = 14;           // Период для %K (классика 14)
    private static final int D_PERIOD = 3;            // Период сглаживания для %D (классика 3)
    private static final int SLOW_PERCENT = 3;        // Замедление для медленного стохастика
    private static final double OVERSOLD = 20.0;      // Зона перепроданности
    private static final double OVERBOUGHT = 80.0;    // Зона перекупленности
    private static final double CENTER = 50.0;        // Центральная линия

    // Для дивергенций: сколько дней искать экстремумы
    private static final int DIVERGENCE_LOOKBACK = 20;

    // ================================================
    // KAFKA КОНФИГУРАЦИЯ
    // ================================================
    private static final String INPUT_TOPIC = "stocksdaily_candles";
    private static final String OUTPUT_TOPIC = "LCStochasticstock";

    @Value("${spring.kafka.bootstrap-servers:localhost:9092}")
    private String bootstrapServers;

    private final ObjectMapper objectMapper = new ObjectMapper()
            .registerModule(new JavaTimeModule())
            .disable(SerializationFeature.WRITE_DATES_AS_TIMESTAMPS);

    private KafkaStreams kafkaStreams;

    // Хранилище истории для каждого символа
    private final Map<String, StochasticHistory> historyStore = new ConcurrentHashMap<>();

    private LocalDateTime startTime;
    private LocalDateTime endTime;
    private final AtomicLong levelsCalculated = new AtomicLong(0);
    private final AtomicLong messagesProcessed = new AtomicLong(0);

    @PostConstruct
    public void init() {
        startTime = LocalDateTime.now();
        log.info("📊 ========== LC: СТОХАСТИЧЕСКИЙ ОСЦИЛЛЯТОР (STOCHASTIC) ==========");
        log.info("📅 Started at: {}", startTime.format(DateTimeFormatter.ofPattern("yyyy-MM-dd HH:mm:ss.SSS")));
        log.info("📋 Input topic: {}", INPUT_TOPIC);
        log.info("📤 Output topic: {}", OUTPUT_TOPIC);
        log.info("⚙️ Параметры Стохастика: K_PERIOD={}, D_PERIOD={}, SLOW={}", K_PERIOD, D_PERIOD, SLOW_PERCENT);
        log.info("⚙️ Зоны: OVERSOLD={}, OVERBOUGHT={}, CENTER={}", OVERSOLD, OVERBOUGHT, CENTER);
        log.info("");
        log.info("📈 Сигналы Стохастика (по классике Лейна/Мерфи):");
        log.info("   1. %K пересекает %D снизу вверх + oversold → потенциальный LONG");
        log.info("   2. %K пересекает %D сверху вниз + overbought → потенциальный SHORT");
        log.info("   3. Дивергенции между ценой и %D → самый сильный сигнал");
        log.info("   4. Выход из зон oversold/overbought → подтверждение разворота");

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
        String appId = "lc-stochastic-" + System.currentTimeMillis();
        props.put(StreamsConfig.APPLICATION_ID_CONFIG, appId);
        props.put(StreamsConfig.BOOTSTRAP_SERVERS_CONFIG, bootstrapServers);
        props.put(StreamsConfig.DEFAULT_KEY_SERDE_CLASS_CONFIG, Serdes.String().getClass());
        props.put(StreamsConfig.DEFAULT_VALUE_SERDE_CLASS_CONFIG, Serdes.String().getClass());
        props.put(StreamsConfig.COMMIT_INTERVAL_MS_CONFIG, 5000);
        props.put(StreamsConfig.NUM_STREAM_THREADS_CONFIG, 1);

        StreamsBuilder builder = new StreamsBuilder();

        KStream<String, String> dailyStream = builder.stream(INPUT_TOPIC,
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
                        StochasticHistory data = parseHistory(historyJson);
                        int minRequired = K_PERIOD + D_PERIOD + SLOW_PERCENT;

                        if (data.prices.size() >= minRequired) {
                            // Рассчитываем %K для каждого дня
                            List<BigDecimal> kList = calculateFastK(data);

                            // Рассчитываем %D (SMA от %K за D_PERIOD)
                            List<BigDecimal> dList = calculateSMA(kList, D_PERIOD);

                            // Рассчитываем медленный %K (SMA от быстрого %K за SLOW_PERCENT)
                            List<BigDecimal> slowKList = calculateSMA(kList, SLOW_PERCENT);

                            // Для каждого дня сохраняем уровни
                            for (int i = K_PERIOD; i < data.prices.size(); i++) {
                                if (i >= slowKList.size() || i >= dList.size()) continue;

                                BigDecimal fastK = kList.get(i);
                                BigDecimal slowK = slowKList.get(i);
                                BigDecimal slowD = dList.get(i);
                                BigDecimal close = data.prices.get(i);
                                String date = data.dates.get(i);

                                // Определяем зону
                                String zone = "NEUTRAL";
                                if (slowK.compareTo(BigDecimal.valueOf(OVERSOLD)) < 0) {
                                    zone = "OVERSOLD";
                                } else if (slowK.compareTo(BigDecimal.valueOf(OVERBOUGHT)) > 0) {
                                    zone = "OVERBOUGHT";
                                }

                                // Пересечение %K и %D
                                boolean crossedAbove = false;
                                boolean crossedBelow = false;
                                if (i > 0) {
                                    BigDecimal prevSlowK = slowKList.get(i - 1);
                                    BigDecimal prevSlowD = dList.get(i - 1);
                                    crossedAbove = prevSlowK.compareTo(prevSlowD) <= 0 && slowK.compareTo(slowD) > 0;
                                    crossedBelow = prevSlowK.compareTo(prevSlowD) >= 0 && slowK.compareTo(slowD) < 0;
                                }

                                // Выход из зон oversold/overbought
                                boolean exitedOversold = false;
                                boolean exitedOverbought = false;
                                if (i > 0) {
                                    BigDecimal prevSlowK = slowKList.get(i - 1);
                                    exitedOversold = prevSlowK.compareTo(BigDecimal.valueOf(OVERSOLD)) <= 0 &&
                                            slowK.compareTo(BigDecimal.valueOf(OVERSOLD)) > 0;
                                    exitedOverbought = prevSlowK.compareTo(BigDecimal.valueOf(OVERBOUGHT)) >= 0 &&
                                            slowK.compareTo(BigDecimal.valueOf(OVERBOUGHT)) < 0;
                                }

                                // Ищем дивергенции (по медленной %D)
                                String divergence = findDivergence(data, dList, i);

                                if (date != null) {
                                    ObjectNode level = objectMapper.createObjectNode();
                                    level.put("symbol", symbol);
                                    level.put("date", date);
                                    level.put("fast_k", fastK);
                                    level.put("slow_k", slowK);
                                    level.put("slow_d", slowD);
                                    level.put("zone", zone);
                                    level.put("crossed_above", crossedAbove);
                                    level.put("crossed_below", crossedBelow);
                                    level.put("exited_oversold", exitedOversold);
                                    level.put("exited_overbought", exitedOverbought);
                                    level.put("divergence", divergence);
                                    level.put("close", close);
                                    level.put("k_period", K_PERIOD);
                                    level.put("d_period", D_PERIOD);
                                    level.put("slow_period", SLOW_PERCENT);
                                    level.put("oversold", OVERSOLD);
                                    level.put("overbought", OVERBOUGHT);

                                    String levelJson = objectMapper.writeValueAsString(level);
                                    results.add(KeyValue.pair(symbol, levelJson));
                                    levelsCalculated.incrementAndGet();

                                    if (levelsCalculated.get() % 1000 == 0) {
                                        log.info("📊 {} [{}]: K={}, D={}, zone={}, divergence={}",
                                                symbol, date,
                                                slowK.setScale(2, RoundingMode.HALF_UP),
                                                slowD.setScale(2, RoundingMode.HALF_UP),
                                                zone, divergence);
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
            long processed = messagesProcessed.incrementAndGet();
            if (processed % 10000 == 0) {
                log.info("📥 Обработано дневных свечей: {}", String.format("%,d", processed));
            }
        });

        kafkaStreams = new KafkaStreams(builder.build(), props);
        kafkaStreams.start();
        log.info("🚀 LCStochastic started with ID: {}", appId);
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

            StochasticHistory data = parseHistory(aggregate);
            data.dates.add(date);
            data.prices.add(close);
            data.highs.add(high);
            data.lows.add(low);

            int maxSize = (K_PERIOD + D_PERIOD + SLOW_PERCENT + DIVERGENCE_LOOKBACK) * 2;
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

    private StochasticHistory parseHistory(String historyJson) throws Exception {
        JsonNode root = objectMapper.readTree(historyJson);
        StochasticHistory data = new StochasticHistory();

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
     * Рассчитывает быстрый %K
     * %K = (close - min_low) / (max_high - min_low) * 100
     * где min_low и max_high за последние K_PERIOD дней
     */
    private List<BigDecimal> calculateFastK(StochasticHistory data) {
        List<BigDecimal> kList = new ArrayList<>();

        for (int i = 0; i < data.prices.size(); i++) {
            if (i < K_PERIOD - 1) {
                kList.add(BigDecimal.ZERO);
                continue;
            }

            int startIdx = i - K_PERIOD + 1;
            BigDecimal minLow = data.lows.get(startIdx);
            BigDecimal maxHigh = data.highs.get(startIdx);

            for (int j = startIdx + 1; j <= i; j++) {
                if (data.lows.get(j).compareTo(minLow) < 0) {
                    minLow = data.lows.get(j);
                }
                if (data.highs.get(j).compareTo(maxHigh) > 0) {
                    maxHigh = data.highs.get(j);
                }
            }

            BigDecimal close = data.prices.get(i);
            BigDecimal range = maxHigh.subtract(minLow);

            if (range.compareTo(BigDecimal.ZERO) == 0) {
                kList.add(BigDecimal.valueOf(50));
            } else {
                BigDecimal k = close.subtract(minLow)
                        .divide(range, 6, RoundingMode.HALF_UP)
                        .multiply(BigDecimal.valueOf(100));
                kList.add(k);
            }
        }

        return kList;
    }

    /**
     * Рассчитывает SMA (простое скользящее среднее)
     */
    private List<BigDecimal> calculateSMA(List<BigDecimal> values, int period) {
        List<BigDecimal> sma = new ArrayList<>();
        if (values == null || values.size() < period) return sma;

        for (int i = 0; i < period - 1; i++) {
            sma.add(BigDecimal.ZERO);
        }

        for (int i = period - 1; i < values.size(); i++) {
            BigDecimal sum = BigDecimal.ZERO;
            for (int j = i - period + 1; j <= i; j++) {
                sum = sum.add(values.get(j));
            }
            sma.add(sum.divide(new BigDecimal(period), 4, RoundingMode.HALF_UP));
        }

        return sma;
    }

    /**
     * Поиск дивергенции между ценой и стохастиком (%D)
     * Возвращает: "BULLISH", "BEARISH" или "NONE"
     */
    private String findDivergence(StochasticHistory data, List<BigDecimal> dList, int currentIndex) {
        try {
            if (currentIndex < DIVERGENCE_LOOKBACK + K_PERIOD) return "NONE";

            int lookbackStart = Math.max(K_PERIOD, currentIndex - DIVERGENCE_LOOKBACK);

            // БЫЧЬЯ ДИВЕРГЕНЦИЯ:
            // Цена: более низкий минимум
            // Стохастик: более высокий минимум
            int priceLowIndex = lookbackStart;
            BigDecimal minPrice = data.prices.get(lookbackStart);
            for (int i = lookbackStart + 1; i <= currentIndex; i++) {
                if (data.prices.get(i).compareTo(minPrice) < 0) {
                    minPrice = data.prices.get(i);
                    priceLowIndex = i;
                }
            }

            int prevPriceLowIndex = -1;
            BigDecimal prevMinPrice = null;
            for (int i = priceLowIndex - 1; i >= lookbackStart; i--) {
                if (prevMinPrice == null || data.prices.get(i).compareTo(prevMinPrice) < 0) {
                    prevMinPrice = data.prices.get(i);
                    prevPriceLowIndex = i;
                }
            }

            if (prevPriceLowIndex >= 0 && priceLowIndex >= 0 &&
                    prevPriceLowIndex < dList.size() && priceLowIndex < dList.size()) {
                BigDecimal dAtLow = dList.get(priceLowIndex);
                BigDecimal prevDAtLow = dList.get(prevPriceLowIndex);

                if (minPrice.compareTo(prevMinPrice) < 0 &&
                        dAtLow.compareTo(prevDAtLow) > 0) {
                    return "BULLISH";
                }
            }

            // МЕДВЕЖЬЯ ДИВЕРГЕНЦИЯ:
            // Цена: более высокий максимум
            // Стохастик: более низкий максимум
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

            if (prevPriceHighIndex >= 0 && priceHighIndex >= 0 &&
                    prevPriceHighIndex < dList.size() && priceHighIndex < dList.size()) {
                BigDecimal dAtHigh = dList.get(priceHighIndex);
                BigDecimal prevDAtHigh = dList.get(prevPriceHighIndex);

                if (maxPrice.compareTo(prevMaxPrice) > 0 &&
                        dAtHigh.compareTo(prevDAtHigh) < 0) {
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
        log.info("🛑 Shutting down LCStochastic...");
        endTime = LocalDateTime.now();

        if (kafkaStreams != null) {
            kafkaStreams.close(Duration.ofSeconds(30));
        }

        String separator = "=".repeat(80);
        log.info(separator);
        log.info("📊 LC: СТОХАСТИК - ОТЧЁТ");
        log.info(separator);
        log.info("   📥 Обработано дневных свечей: {}", String.format("%,d", messagesProcessed.get()));
        log.info("   📐 Рассчитано уровней:          {}", String.format("%,d", levelsCalculated.get()));
        log.info("   ⚙️ Параметры: K={}, D={}, SLOW={}", K_PERIOD, D_PERIOD, SLOW_PERCENT);
        log.info("   📤 Выходной топик:              {}", OUTPUT_TOPIC);
        if (startTime != null && endTime != null) {
            Duration duration = Duration.between(startTime, endTime);
            log.info("   ⏱️ Длительность: {} ms ({} сек)", duration.toMillis(), duration.getSeconds());
        }
        log.info(separator);
        log.info("⚠️  Если расчёт завершён, закомментируйте @Component в LCStochastic");
    }

    // ==================== ВНУТРЕННИЕ КЛАССЫ ====================

    private static class StochasticHistory {
        List<BigDecimal> prices = new ArrayList<>();
        List<String> dates = new ArrayList<>();
        List<BigDecimal> highs = new ArrayList<>();
        List<BigDecimal> lows = new ArrayList<>();
    }
}