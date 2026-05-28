// Файл: StockWeeklyCandleAggregator.java
// Путь: com.example.quote_service.kafka.StockWeeklyCandleAggregator

package com.example.quote_service.kafka;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.databind.node.ObjectNode;
import org.apache.kafka.common.serialization.Serdes;
import org.apache.kafka.streams.KafkaStreams;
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
import java.time.Duration;
import java.time.LocalDate;
import java.time.LocalDateTime;
import java.time.format.DateTimeFormatter;
import java.time.temporal.IsoFields;
import java.util.*;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.atomic.AtomicLong;

/**
 * StockWeeklyCandleAggregator - Агрегатор недельных свечей для АКЦИЙ
 *
 * ЧТО ДЕЛАЕТ:
 * - Читает дневные свечи из топика "stocksdaily_candles"
 * - Агрегирует их в недельные свечи (понедельник - воскресенье)
 * - Сохраняет в топик "stocksweekly_candles"
 *
 * ЗАЧЕМ:
 * - Для стратегий нужен недельный таймфрейм
 * - Недельный анализ определяет ГЛАВНЫЙ ТРЕНД
 */
//@Component  // РАСКОММЕНТИРУЙ ДЛЯ ОДНОКРАТНОГО ЗАПУСКА!
public class StockWeeklyCandleAggregator {

    private static final Logger log = LoggerFactory.getLogger(StockWeeklyCandleAggregator.class);

    private static final String INPUT_TOPIC = "stocksdaily_candles";
    private static final String OUTPUT_TOPIC = "stocksweekly_candles";

    @Value("${spring.kafka.bootstrap-servers:localhost:9092}")
    private String bootstrapServers;

    private final ObjectMapper objectMapper = new ObjectMapper();
    private KafkaStreams kafkaStreams;

    private final AtomicLong dailyProcessed = new AtomicLong(0);
    private final AtomicLong weeklyCreated = new AtomicLong(0);
    private final Map<String, Integer> symbolsProcessed = new ConcurrentHashMap<>();

    private LocalDateTime startTime;
    private LocalDateTime endTime;

    @PostConstruct
    public void init() {
        startTime = LocalDateTime.now();
        log.info("📅 ========== STOCK WCA: АГРЕГАТОР НЕДЕЛЬНЫХ СВЕЧЕЙ (АКЦИИ) ==========");
        log.info("📅 Started at: {}", startTime.format(DateTimeFormatter.ofPattern("yyyy-MM-dd HH:mm:ss.SSS")));
        log.info("📋 Input topic: {}", INPUT_TOPIC);
        log.info("📤 Output topic: {}", OUTPUT_TOPIC);
        log.info("📆 Агрегация: понедельник → воскресенье");

        startStreams();
    }

    private void startStreams() {
        Properties props = new Properties();
        String appId = "stock-weekly-candle-aggregator-" + System.currentTimeMillis();
        props.put(StreamsConfig.APPLICATION_ID_CONFIG, appId);
        props.put(StreamsConfig.BOOTSTRAP_SERVERS_CONFIG, bootstrapServers);
        props.put(StreamsConfig.DEFAULT_KEY_SERDE_CLASS_CONFIG, Serdes.String().getClass());
        props.put(StreamsConfig.DEFAULT_VALUE_SERDE_CLASS_CONFIG, Serdes.String().getClass());
        props.put(StreamsConfig.COMMIT_INTERVAL_MS_CONFIG, 5000);
        props.put(StreamsConfig.NUM_STREAM_THREADS_CONFIG, 1);

        StreamsBuilder builder = new StreamsBuilder();

        KStream<String, String> dailyStream = builder.stream(INPUT_TOPIC,
                Consumed.with(Serdes.String(), Serdes.String()));

        KGroupedStream<String, String> groupedBySymbolAndWeek = dailyStream
                .selectKey((key, value) -> extractWeekKey(value))
                .groupByKey(Grouped.with(Serdes.String(), Serdes.String()));

        KTable<String, String> weeklyCandles = groupedBySymbolAndWeek
                .aggregate(
                        () -> "{}",
                        (key, dailyCandle, aggregate) -> aggregateWeeklyCandle(aggregate, dailyCandle),
                        Materialized.with(Serdes.String(), Serdes.String())
                );

        weeklyCandles.toStream().to(OUTPUT_TOPIC, Produced.with(Serdes.String(), Serdes.String()));

        dailyStream.foreach((key, value) -> {
            long processed = dailyProcessed.incrementAndGet();
            if (processed % 10000 == 0) {
                log.info("📊 Обработано дневных свечей: {}, создано недельных: {}",
                        String.format("%,d", processed), String.format("%,d", weeklyCreated.get()));
            }
        });

        kafkaStreams = new KafkaStreams(builder.build(), props);
        kafkaStreams.start();
        log.info("🚀 StockWeeklyCandleAggregator started with ID: {}", appId);
    }

    private String extractWeekKey(String dailyCandleJson) {
        try {
            JsonNode json = objectMapper.readTree(dailyCandleJson);
            String symbol = json.has("symbol") ? json.get("symbol").asText() : "UNKNOWN";
            String date = json.has("date") ? json.get("date").asText() : "";

            LocalDate candleDate = LocalDate.parse(date);
            int weekNumber = candleDate.get(IsoFields.WEEK_OF_WEEK_BASED_YEAR);
            int year = candleDate.getYear();

            return symbol + "_" + year + "_W" + weekNumber;
        } catch (Exception e) {
            return "UNKNOWN_UNKNOWN";
        }
    }

    private String aggregateWeeklyCandle(String aggregate, String dailyCandle) {
        try {
            JsonNode dailyJson = objectMapper.readTree(dailyCandle);

            if (!dailyJson.has("open") || !dailyJson.has("high") ||
                    !dailyJson.has("low") || !dailyJson.has("close")) {
                return aggregate;
            }

            BigDecimal open = new BigDecimal(dailyJson.get("open").asText());
            BigDecimal high = new BigDecimal(dailyJson.get("high").asText());
            BigDecimal low = new BigDecimal(dailyJson.get("low").asText());
            BigDecimal close = new BigDecimal(dailyJson.get("close").asText());
            long volume = dailyJson.has("volume") ? dailyJson.get("volume").asLong() : 0;
            String date = dailyJson.has("date") ? dailyJson.get("date").asText() : "";
            String symbol = dailyJson.has("symbol") ? dailyJson.get("symbol").asText() : "UNKNOWN";

            if (aggregate.equals("{}")) {
                weeklyCreated.incrementAndGet();
                ObjectNode weekly = objectMapper.createObjectNode();
                weekly.put("open", open);
                weekly.put("high", high);
                weekly.put("low", low);
                weekly.put("close", close);
                weekly.put("volume", volume);
                weekly.put("date", date);
                weekly.put("week_end_date", date);
                weekly.put("symbol", symbol);
                weekly.put("candles_count", 1);
                return objectMapper.writeValueAsString(weekly);
            }

            JsonNode weeklyJson = objectMapper.readTree(aggregate);
            ObjectNode weekly = (ObjectNode) weeklyJson;

            BigDecimal currentHigh = new BigDecimal(weekly.get("high").asText());
            BigDecimal currentLow = new BigDecimal(weekly.get("low").asText());
            long currentVolume = weekly.has("volume") ? weekly.get("volume").asLong() : 0;
            int currentCount = weekly.has("candles_count") ? weekly.get("candles_count").asInt() : 0;

            if (high.compareTo(currentHigh) > 0) weekly.put("high", high);
            if (low.compareTo(currentLow) < 0) weekly.put("low", low);
            weekly.put("close", close);
            weekly.put("volume", currentVolume + volume);
            weekly.put("candles_count", currentCount + 1);
            weekly.put("week_end_date", date);

            return objectMapper.writeValueAsString(weekly);

        } catch (Exception e) {
            log.debug("Error aggregating weekly candle: {}", e.getMessage());
            return aggregate;
        }
    }

    @PreDestroy
    public void shutdown() {
        log.info("🛑 Shutting down StockWeeklyCandleAggregator...");
        endTime = LocalDateTime.now();

        if (kafkaStreams != null) {
            kafkaStreams.close(Duration.ofSeconds(30));
        }

        String separator = "=".repeat(80);
        log.info(separator);
        log.info("📊 STOCK WCA: АГРЕГАЦИЯ НЕДЕЛЬНЫХ СВЕЧЕЙ (АКЦИИ) - ОТЧЁТ");
        log.info(separator);
        log.info("   📥 Обработано дневных свечей: {}", String.format("%,d", dailyProcessed.get()));
        log.info("   📤 Создано недельных свечей:  {}", String.format("%,d", weeklyCreated.get()));
        log.info("   🏢 Уникальных символов:       {}", symbolsProcessed.size());
        log.info("   📤 Выходной топик:            {}", OUTPUT_TOPIC);
        if (startTime != null && endTime != null) {
            Duration duration = Duration.between(startTime, endTime);
            log.info("   ⏱️ Длительность: {} ms ({} сек)", duration.toMillis(), duration.getSeconds());
        }
        log.info(separator);
    }
}