// Файл: LSSkalzyhaySrednyy.java
// Путь: com.example.quote_service.kafka.SkalzyhaySrednyy.LSSkalzyhaySrednyy

package com.example.quote_service.kafka.SkalzyhaySrednyy;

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
 * LSSkalzyhaySrednyy - Level Calculator для стратегии скользящих средних
 *
 * ЧТО ЭТОТ КЛАСС ДЕЛАЕТ:
 * Читает дневные свечи из топика "daily_candles"
 * Вычисляет для каждого дня: MA_fast, MA_slow
 * Сохраняет результаты в топик "LCSkalzyhaySrednyy" через KStream.to()
 *
 * НЕ ДЕЛАЕТ:
 * Не вычисляет сигналы (это работа SkalzyhaySrednyy)
 * Не торгует
 */
//@Component
public class LSSkalzyhaySrednyy {

    private static final Logger log = LoggerFactory.getLogger(LSSkalzyhaySrednyy.class);

    // ================================================
    // НАСТРОЙКИ СТРАТЕГИИ (жёстко в коде)
    // ================================================

    private static final int FAST_PERIOD = 10;
    private static final int SLOW_PERIOD = 40;

    // ================================================
    // KAFKA КОНФИГУРАЦИЯ
    // ================================================

    private static final String INPUT_TOPIC = "daily_candles";
    private static final String OUTPUT_TOPIC = "LCSkalzyhaySrednyy";

    @Value("${spring.kafka.bootstrap-servers:localhost:9092}")
    private String bootstrapServers;

    private final ObjectMapper objectMapper = new ObjectMapper()
            .registerModule(new JavaTimeModule())
            .disable(SerializationFeature.WRITE_DATES_AS_TIMESTAMPS);

    private KafkaStreams kafkaStreams;

    // Хранилище истории цен для каждого символа
    private final Map<String, LinkedList<BigDecimal>> priceHistory = new ConcurrentHashMap<>();

    private LocalDateTime startTime;
    private LocalDateTime endTime;

    @PostConstruct
    public void init() {
        startTime = LocalDateTime.now();
        log.info("📊 ========== LS: СКОЛЬЗЯЩИЕ СРЕДНИЕ (КЛАССИЧЕСКАЯ) ==========");
        log.info("📅 Started at: {}", startTime.format(DateTimeFormatter.ofPattern("yyyy-MM-dd HH:mm:ss.SSS")));
        log.info("📋 Input topic: {}", INPUT_TOPIC);
        log.info("📤 Output topic: {}", OUTPUT_TOPIC);
        log.info("⚙️ Параметры: FAST_PERIOD={}, SLOW_PERIOD={}", FAST_PERIOD, SLOW_PERIOD);

        startStreams();
    }

    private void startStreams() {
        Properties props = new Properties();
        String appId = "ls-skalzyhay-srednyy-" + System.currentTimeMillis();
        props.put(StreamsConfig.APPLICATION_ID_CONFIG, appId);
        props.put(StreamsConfig.BOOTSTRAP_SERVERS_CONFIG, bootstrapServers);
        props.put(StreamsConfig.DEFAULT_KEY_SERDE_CLASS_CONFIG, Serdes.String().getClass());
        props.put(StreamsConfig.DEFAULT_VALUE_SERDE_CLASS_CONFIG, Serdes.String().getClass());
        props.put(StreamsConfig.COMMIT_INTERVAL_MS_CONFIG, 5000);
        props.put(StreamsConfig.NUM_STREAM_THREADS_CONFIG, 1);

        StreamsBuilder builder = new StreamsBuilder();

        // Читаем поток дневных свечей
        KStream<String, String> dailyStream = builder.stream(INPUT_TOPIC,
                Consumed.with(Serdes.String(), Serdes.String()));

        // Группируем по символу и агрегируем историю
        KGroupedStream<String, String> groupedBySymbol = dailyStream
                .selectKey((key, value) -> extractSymbol(value))
                .groupByKey(Grouped.with(Serdes.String(), Serdes.String()));

        // Агрегируем историю свечей в состояние (храним последние SLOW_PERIOD цен)
        KTable<String, String> historyTable = groupedBySymbol
                .aggregate(
                        () -> "[]",
                        (symbol, dailyCandle, aggregate) -> addToHistory(aggregate, dailyCandle),
                        Materialized.with(Serdes.String(), Serdes.String())
                );

        // Преобразуем историю в уровни MA и отправляем в выходной топик
        historyTable.toStream()
                .flatMap((symbol, historyJson) -> {
                    List<KeyValue<String, String>> results = new ArrayList<>();
                    try {
                        // Получаем список последних цен из истории
                        List<BigDecimal> prices = extractPricesFromHistory(historyJson);
                        if (prices.size() >= SLOW_PERIOD) {
                            // Для каждого дня в истории рассчитываем MA
                            for (int i = SLOW_PERIOD - 1; i < prices.size(); i++) {
                                BigDecimal maFast = calculateMA(prices, i - FAST_PERIOD + 1, i);
                                BigDecimal maSlow = calculateMA(prices, i - SLOW_PERIOD + 1, i);
                                BigDecimal close = prices.get(i);
                                String date = extractDateFromHistory(historyJson, i);

                                if (date != null && maFast != null && maSlow != null) {
                                    ObjectNode level = objectMapper.createObjectNode();
                                    level.put("symbol", symbol);
                                    level.put("date", date);
                                    level.put("ma_fast", maFast);
                                    level.put("ma_slow", maSlow);
                                    level.put("close", close);

                                    String levelJson = objectMapper.writeValueAsString(level);
                                    results.add(KeyValue.pair(symbol, levelJson));

                                    log.debug("📊 {} [{}]: MA_fast={}, MA_slow={}, close={}",
                                            symbol, date, maFast, maSlow, close);
                                }
                            }
                        }
                    } catch (Exception e) {
                        log.debug("Error processing history for {}: {}", symbol, e.getMessage());
                    }
                    return results;
                })
                .to(OUTPUT_TOPIC, Produced.with(Serdes.String(), Serdes.String()));

        kafkaStreams = new KafkaStreams(builder.build(), props);

        kafkaStreams.setStateListener((newState, oldState) -> {
            if (newState == KafkaStreams.State.RUNNING) {
                log.info("✅ LSSkalzyhaySrednyy is running");
            }
        });

        kafkaStreams.start();
        log.info("🚀 LSSkalzyhaySrednyy started with ID: {}", appId);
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

            Map<String, Object> dailyMap = Map.of(
                    "date", date,
                    "close", close
            );
            String dailyJson = objectMapper.writeValueAsString(dailyMap);

            if (aggregate.equals("[]")) {
                return "[" + dailyJson + "]";
            }
            return aggregate.substring(0, aggregate.length() - 1) + "," + dailyJson + "]";
        } catch (Exception e) {
            return aggregate;
        }
    }

    private List<BigDecimal> extractPricesFromHistory(String historyJson) throws Exception {
        JsonNode array = objectMapper.readTree(historyJson);
        List<BigDecimal> prices = new ArrayList<>();
        for (JsonNode node : array) {
            prices.add(new BigDecimal(node.get("close").asText()));
        }
        return prices;
    }

    private String extractDateFromHistory(String historyJson, int index) throws Exception {
        JsonNode array = objectMapper.readTree(historyJson);
        if (index < array.size()) {
            return array.get(index).get("date").asText();
        }
        return null;
    }

    private BigDecimal calculateMA(List<BigDecimal> prices, int startIndex, int endIndex) {
        if (startIndex < 0 || endIndex >= prices.size() || startIndex > endIndex) {
            return null;
        }
        BigDecimal sum = BigDecimal.ZERO;
        for (int i = startIndex; i <= endIndex; i++) {
            sum = sum.add(prices.get(i));
        }
        int count = endIndex - startIndex + 1;
        return sum.divide(new BigDecimal(count), 2, RoundingMode.HALF_UP);
    }

    @PreDestroy
    public void shutdown() {
        log.info("🛑 Shutting down LSSkalzyhaySrednyy...");
        endTime = LocalDateTime.now();

        if (kafkaStreams != null) {
            try {
                kafkaStreams.close(Duration.ofSeconds(30));
            } catch (Exception e) {
                log.error("Error closing streams: {}", e.getMessage());
            }
        }

        printReport();
    }

    private void printReport() {
        String separator = "=".repeat(80);
        log.info(separator);
        log.info("📊 LS: СКОЛЬЗЯЩИЕ СРЕДНИЕ - ОТЧЁТ");
        log.info(separator);
        log.info("   ⚙️ Параметры: FAST={}, SLOW={}", FAST_PERIOD, SLOW_PERIOD);
        log.info("   📤 Выходной топик: {}", OUTPUT_TOPIC);
        if (startTime != null && endTime != null) {
            Duration duration = Duration.between(startTime, endTime);
            log.info("   ⏱️ Длительность: {} ms ({} сек)", duration.toMillis(), duration.getSeconds());
        }
        log.info(separator);
    }
}