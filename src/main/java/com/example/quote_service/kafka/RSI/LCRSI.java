// Файл: LCRSI.java
// Путь: com.example.quote_service.kafka.RSI.LCRSI

package com.example.quote_service.kafka.RSI;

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
 * LCRSI - Level Calculator для стратегии RSI (Relative Strength Index)
 *
 * ЧТО ДЕЛАЕТ:
 * - Читает дневные свечи из "daily_candles"
 * - Рассчитывает RSI(14) по классической формуле Уайлдера
 * - Определяет зоны: oversold (<30), overbought (>70)
 * - Ищет бычьи и медвежьи дивергенции между ценой и RSI
 * - Рассчитывает MA200 для фильтрации тренда
 * - Сохраняет результаты в топик "LCRSI"
 */
//@Component  // РАСКОММЕНТИРУЙ ДЛЯ ОДНОКРАТНОГО РАСЧЁТА!
public class LCRSI {

    private static final Logger log = LoggerFactory.getLogger(LCRSI.class);

    // ================================================
    // ПАРАМЕТРЫ RSI (классика Уайлдера)
    // ================================================
    private static final int RSI_PERIOD = 14;
    private static final double OVERSOLD = 30.0;
    private static final double OVERBOUGHT = 70.0;
    private static final double CENTER = 50.0;
    private static final int TREND_MA_PERIOD = 200;
    private static final int DIVERGENCE_LOOKBACK = 20;

    // ================================================
    // KAFKA КОНФИГУРАЦИЯ
    // ================================================
    private static final String INPUT_TOPIC = "daily_candles";
    private static final String OUTPUT_TOPIC = "LCRSI";

    @Value("${spring.kafka.bootstrap-servers:localhost:9092}")
    private String bootstrapServers;

    private final ObjectMapper objectMapper = new ObjectMapper()
            .registerModule(new JavaTimeModule())
            .disable(SerializationFeature.WRITE_DATES_AS_TIMESTAMPS);

    private KafkaStreams kafkaStreams;

    private LocalDateTime startTime;
    private LocalDateTime endTime;
    private final AtomicLong levelsCalculated = new AtomicLong(0);
    private final AtomicLong messagesProcessed = new AtomicLong(0);

    @PostConstruct
    public void init() {
        startTime = LocalDateTime.now();
        log.info("📊 ========== LC: RSI (RELATIVE STRENGTH INDEX) ==========");
        log.info("📅 Started at: {}", startTime.format(DateTimeFormatter.ofPattern("yyyy-MM-dd HH:mm:ss.SSS")));
        log.info("📋 Input topic: {}", INPUT_TOPIC);
        log.info("📤 Output topic: {}", OUTPUT_TOPIC);
        log.info("⚙️ RSI: PERIOD={}, OVERSOLD={}, OVERBOUGHT={}", RSI_PERIOD, OVERSOLD, OVERBOUGHT);
        log.info("⚙️ Тренд-фильтр: MA{}", TREND_MA_PERIOD);
        log.info("📐 Дивергенции: поиск за {} дней", DIVERGENCE_LOOKBACK);

        ensureTopicExists();
        startStreams();
    }

    private void ensureTopicExists() {
        try {
            Properties adminProps = new Properties();
            adminProps.put(AdminClientConfig.BOOTSTRAP_SERVERS_CONFIG, bootstrapServers);
            try (AdminClient admin = AdminClient.create(adminProps)) {
                Set<String> existing = admin.listTopics().names().get(10, TimeUnit.SECONDS);
                if (!existing.contains(OUTPUT_TOPIC)) {
                    admin.createTopics(Collections.singletonList(
                            new NewTopic(OUTPUT_TOPIC, 3, (short) 1))).all().get(10, TimeUnit.SECONDS);
                    Thread.sleep(2000);
                    log.info("✅ Топик {} создан", OUTPUT_TOPIC);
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
        String appId = "lc-rsi-" + System.currentTimeMillis();
        props.put(StreamsConfig.APPLICATION_ID_CONFIG, appId);
        props.put(StreamsConfig.BOOTSTRAP_SERVERS_CONFIG, bootstrapServers);
        props.put(StreamsConfig.DEFAULT_KEY_SERDE_CLASS_CONFIG, Serdes.String().getClass());
        props.put(StreamsConfig.DEFAULT_VALUE_SERDE_CLASS_CONFIG, Serdes.String().getClass());
        props.put(StreamsConfig.COMMIT_INTERVAL_MS_CONFIG, 5000);
        props.put(StreamsConfig.NUM_STREAM_THREADS_CONFIG, 1);

        StreamsBuilder builder = new StreamsBuilder();

        KStream<String, String> dailyStream = builder.stream(INPUT_TOPIC,
                Consumed.with(Serdes.String(), Serdes.String()));

        KGroupedStream<String, String> grouped = dailyStream
                .selectKey((k, v) -> extractSymbol(v))
                .groupByKey(Grouped.with(Serdes.String(), Serdes.String()));

        KTable<String, String> historyTable = grouped.aggregate(
                () -> "{\"prices\":[],\"dates\":[]}",
                (symbol, candle, agg) -> addToHistory(agg, candle),
                Materialized.with(Serdes.String(), Serdes.String()));

        historyTable.toStream()
                .flatMap((symbol, historyJson) -> {
                    List<KeyValue<String, String>> results = new ArrayList<>();
                    try {
                        RSIHistory data = parseHistory(historyJson);
                        int minRequired = RSI_PERIOD + 1;

                        if (data.prices.size() >= minRequired) {
                            List<BigDecimal> rsiList = calculateRSI(data.prices);
                            List<BigDecimal> ma200List = calculateSMA(data.prices, TREND_MA_PERIOD);

                            for (int i = RSI_PERIOD; i < data.prices.size(); i++) {
                                if (i >= rsiList.size()) continue;

                                BigDecimal rsi = rsiList.get(i);
                                BigDecimal close = data.prices.get(i);
                                String date = data.dates.get(i);

                                String zone = "NEUTRAL";
                                if (rsi.compareTo(BigDecimal.valueOf(OVERSOLD)) < 0) zone = "OVERSOLD";
                                else if (rsi.compareTo(BigDecimal.valueOf(OVERBOUGHT)) > 0) zone = "OVERBOUGHT";

                                String trend = determineTrend(close, ma200List, i);
                                String divergence = findDivergence(data, rsiList, i);

                                boolean crossedAbove = false;
                                boolean crossedBelow = false;
                                if (i > 0) {
                                    BigDecimal prev = rsiList.get(i - 1);
                                    crossedAbove = prev.compareTo(BigDecimal.valueOf(CENTER)) <= 0
                                            && rsi.compareTo(BigDecimal.valueOf(CENTER)) > 0;
                                    crossedBelow = prev.compareTo(BigDecimal.valueOf(CENTER)) >= 0
                                            && rsi.compareTo(BigDecimal.valueOf(CENTER)) < 0;
                                }

                                if (date != null) {
                                    ObjectNode level = objectMapper.createObjectNode();
                                    level.put("symbol", symbol);
                                    level.put("date", date);
                                    level.put("rsi", rsi);
                                    level.put("zone", zone);
                                    level.put("trend", trend);
                                    level.put("divergence", divergence);
                                    level.put("crossed_above_center", crossedAbove);
                                    level.put("crossed_below_center", crossedBelow);
                                    level.put("close", close);
                                    level.put("rsi_period", RSI_PERIOD);
                                    level.put("oversold", OVERSOLD);
                                    level.put("overbought", OVERBOUGHT);
                                    level.put("ma200_period", TREND_MA_PERIOD);

                                    results.add(KeyValue.pair(symbol, objectMapper.writeValueAsString(level)));
                                    levelsCalculated.incrementAndGet();

                                    if (levelsCalculated.get() % 1000 == 0) {
                                        log.info("📊 {} [{}]: RSI={}, zone={}, trend={}, divergence={}",
                                                symbol, date,
                                                rsi.setScale(2, RoundingMode.HALF_UP),
                                                zone, trend, divergence);
                                    }
                                }
                            }
                        }
                    } catch (Exception e) {
                        log.debug("Error processing {}: {}", symbol, e.getMessage());
                    }
                    return results;
                })
                .to(OUTPUT_TOPIC, Produced.with(Serdes.String(), Serdes.String()));

        dailyStream.foreach((k, v) -> {
            long cnt = messagesProcessed.incrementAndGet();
            if (cnt % 10000 == 0) log.info("📥 Обработано дневных свечей: {}", String.format("%,d", cnt));
        });

        kafkaStreams = new KafkaStreams(builder.build(), props);
        kafkaStreams.start();
        log.info("🚀 LCRSI started with ID: {}", appId);
    }

    private String extractSymbol(String json) {
        try { return objectMapper.readTree(json).get("symbol").asText(); } catch (Exception e) { return "UNKNOWN"; }
    }

    private String addToHistory(String aggregate, String candleJson) {
        try {
            JsonNode c = objectMapper.readTree(candleJson);
            String date = c.get("date").asText();
            BigDecimal close = new BigDecimal(c.get("close").asText());

            RSIHistory data = parseHistory(aggregate);
            data.dates.add(date);
            data.prices.add(close);

            int maxSize = (RSI_PERIOD + TREND_MA_PERIOD + DIVERGENCE_LOOKBACK) * 2;
            while (data.dates.size() > maxSize) {
                data.dates.remove(0);
                data.prices.remove(0);
            }

            ObjectNode res = objectMapper.createObjectNode();
            res.put("prices", objectMapper.valueToTree(data.prices.stream().map(BigDecimal::toString).toArray()));
            res.put("dates", objectMapper.valueToTree(data.dates.toArray()));
            return objectMapper.writeValueAsString(res);
        } catch (Exception e) {
            return aggregate;
        }
    }

    private RSIHistory parseHistory(String json) throws Exception {
        JsonNode root = objectMapper.readTree(json);
        RSIHistory data = new RSIHistory();
        if (root.has("prices")) for (JsonNode n : root.get("prices")) data.prices.add(new BigDecimal(n.asText()));
        if (root.has("dates"))  for (JsonNode n : root.get("dates"))  data.dates.add(n.asText());
        return data;
    }

    private List<BigDecimal> calculateRSI(List<BigDecimal> prices) {
        List<BigDecimal> rsi = new ArrayList<>();
        if (prices.size() < RSI_PERIOD + 1) return rsi;

        for (int i = 0; i < RSI_PERIOD; i++) rsi.add(BigDecimal.ZERO);

        BigDecimal avgGain = BigDecimal.ZERO;
        BigDecimal avgLoss = BigDecimal.ZERO;

        for (int i = 1; i <= RSI_PERIOD; i++) {
            BigDecimal change = prices.get(i).subtract(prices.get(i - 1));
            if (change.compareTo(BigDecimal.ZERO) > 0) avgGain = avgGain.add(change);
            else avgLoss = avgLoss.add(change.abs());
        }

        avgGain = avgGain.divide(BigDecimal.valueOf(RSI_PERIOD), 6, RoundingMode.HALF_UP);
        avgLoss = avgLoss.divide(BigDecimal.valueOf(RSI_PERIOD), 6, RoundingMode.HALF_UP);

        BigDecimal rs = avgGain.divide(avgLoss, 6, RoundingMode.HALF_UP);
        rsi.add(BigDecimal.valueOf(100).subtract(
                BigDecimal.valueOf(100).divide(BigDecimal.ONE.add(rs), 6, RoundingMode.HALF_UP)));

        for (int i = RSI_PERIOD + 1; i < prices.size(); i++) {
            BigDecimal change = prices.get(i).subtract(prices.get(i - 1));
            if (change.compareTo(BigDecimal.ZERO) > 0) {
                avgGain = avgGain.multiply(BigDecimal.valueOf(RSI_PERIOD - 1)).add(change)
                        .divide(BigDecimal.valueOf(RSI_PERIOD), 6, RoundingMode.HALF_UP);
                avgLoss = avgLoss.multiply(BigDecimal.valueOf(RSI_PERIOD - 1))
                        .divide(BigDecimal.valueOf(RSI_PERIOD), 6, RoundingMode.HALF_UP);
            } else {
                avgGain = avgGain.multiply(BigDecimal.valueOf(RSI_PERIOD - 1))
                        .divide(BigDecimal.valueOf(RSI_PERIOD), 6, RoundingMode.HALF_UP);
                avgLoss = avgLoss.multiply(BigDecimal.valueOf(RSI_PERIOD - 1)).add(change.abs())
                        .divide(BigDecimal.valueOf(RSI_PERIOD), 6, RoundingMode.HALF_UP);
            }

            if (avgLoss.compareTo(BigDecimal.ZERO) == 0) {
                rsi.add(BigDecimal.valueOf(100));
            } else {
                rs = avgGain.divide(avgLoss, 6, RoundingMode.HALF_UP);
                rsi.add(BigDecimal.valueOf(100).subtract(
                        BigDecimal.valueOf(100).divide(BigDecimal.ONE.add(rs), 6, RoundingMode.HALF_UP)));
            }
        }
        return rsi;
    }

    private List<BigDecimal> calculateSMA(List<BigDecimal> prices, int period) {
        List<BigDecimal> sma = new ArrayList<>();
        if (prices.size() < period) return sma;
        for (int i = 0; i < period - 1; i++) sma.add(BigDecimal.ZERO);
        for (int i = period - 1; i < prices.size(); i++) {
            BigDecimal sum = BigDecimal.ZERO;
            for (int j = i - period + 1; j <= i; j++) sum = sum.add(prices.get(j));
            sma.add(sum.divide(BigDecimal.valueOf(period), 4, RoundingMode.HALF_UP));
        }
        return sma;
    }

    private String determineTrend(BigDecimal close, List<BigDecimal> smaList, int index) {
        if (smaList == null || index >= smaList.size()) return "NEUTRAL";
        BigDecimal ma = smaList.get(index);
        if (ma == null || ma.compareTo(BigDecimal.ZERO) == 0) return "NEUTRAL";
        return close.compareTo(ma) > 0 ? "BULLISH" : "BEARISH";
    }

    private String findDivergence(RSIHistory data, List<BigDecimal> rsiList, int currentIndex) {
        try {
            if (currentIndex < DIVERGENCE_LOOKBACK + RSI_PERIOD) return "NONE";
            int lookbackStart = Math.max(RSI_PERIOD, currentIndex - DIVERGENCE_LOOKBACK);

            // Бычья дивергенция: цена ниже, RSI выше
            int priceLowIdx = lookbackStart;
            BigDecimal minPrice = data.prices.get(lookbackStart);
            for (int i = lookbackStart + 1; i <= currentIndex; i++) {
                if (data.prices.get(i).compareTo(minPrice) < 0) {
                    minPrice = data.prices.get(i);
                    priceLowIdx = i;
                }
            }
            int prevLowIdx = -1;
            BigDecimal prevMin = null;
            for (int i = priceLowIdx - 1; i >= lookbackStart; i--) {
                if (prevMin == null || data.prices.get(i).compareTo(prevMin) < 0) {
                    prevMin = data.prices.get(i);
                    prevLowIdx = i;
                }
            }
            if (prevLowIdx >= 0 && priceLowIdx >= 0) {
                if (minPrice.compareTo(prevMin) < 0 &&
                        rsiList.get(priceLowIdx).compareTo(rsiList.get(prevLowIdx)) > 0) {
                    return "BULLISH";
                }
            }

            // Медвежья дивергенция: цена выше, RSI ниже
            int priceHighIdx = lookbackStart;
            BigDecimal maxPrice = data.prices.get(lookbackStart);
            for (int i = lookbackStart + 1; i <= currentIndex; i++) {
                if (data.prices.get(i).compareTo(maxPrice) > 0) {
                    maxPrice = data.prices.get(i);
                    priceHighIdx = i;
                }
            }
            int prevHighIdx = -1;
            BigDecimal prevMax = null;
            for (int i = priceHighIdx - 1; i >= lookbackStart; i--) {
                if (prevMax == null || data.prices.get(i).compareTo(prevMax) > 0) {
                    prevMax = data.prices.get(i);
                    prevHighIdx = i;
                }
            }
            if (prevHighIdx >= 0 && priceHighIdx >= 0) {
                if (maxPrice.compareTo(prevMax) > 0 &&
                        rsiList.get(priceHighIdx).compareTo(rsiList.get(prevHighIdx)) < 0) {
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
        endTime = LocalDateTime.now();
        if (kafkaStreams != null) kafkaStreams.close(Duration.ofSeconds(30));
        log.info("📊 LCRSI завершён. Рассчитано уровней: {}", String.format("%,d", levelsCalculated.get()));
    }

    private static class RSIHistory {
        List<BigDecimal> prices = new ArrayList<>();
        List<String> dates = new ArrayList<>();
    }
}