// Файл: StocksDailyCandleAggregator.java
// Путь: com.example.quote_service.kafka.StocksDailyCandleAggregator

package com.example.quote_service.kafka;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.databind.node.ObjectNode;
import org.apache.kafka.clients.consumer.ConsumerConfig;
import org.apache.kafka.common.serialization.Serdes;
import org.apache.kafka.streams.KafkaStreams;
import org.apache.kafka.streams.StreamsBuilder;
import org.apache.kafka.streams.StreamsConfig;
import org.apache.kafka.streams.Topology;
import org.apache.kafka.streams.kstream.*;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.beans.factory.annotation.Value;

import jakarta.annotation.PostConstruct;
import jakarta.annotation.PreDestroy;
import org.springframework.stereotype.Component;

import java.io.File;
import java.io.FileWriter;
import java.io.PrintWriter;
import java.math.BigDecimal;
import java.nio.file.Paths;
import java.time.Duration;
import java.time.LocalDate;
import java.time.LocalDateTime;
import java.time.format.DateTimeFormatter;
import java.util.*;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.atomic.AtomicLong;

/**
 * Агрегатор минутных свечей акций в дневные
 *
 * Читает топик "quotes_stocks" (минутные свечи акций)
 * Агрегирует в дневные свечи
 * Пишет в топик "stocksdaily_candles"
 */
@Component
public class StocksDailyCandleAggregator {

    private static final Logger log = LoggerFactory.getLogger(StocksDailyCandleAggregator.class);

    private static final String INPUT_TOPIC = "quotes_stocks";
    private static final String OUTPUT_TOPIC = "stocksdaily_candles";
    private static final String PROGRESS_FILE = "logs/stocks_aggregation_progress.json";
    private static final String REPORT_FILE = "logs/stocks_aggregation_report.txt";

    @Value("${spring.kafka.bootstrap-servers:localhost:9092}")
    private String bootstrapServers;

    private final ObjectMapper objectMapper = new ObjectMapper();
    private KafkaStreams kafkaStreams;

    private final AtomicLong messagesProcessed = new AtomicLong(0);
    private final AtomicLong dailyCandlesCreated = new AtomicLong(0);
    private final Map<String, Integer> symbolsProcessed = new ConcurrentHashMap<>();

    private LocalDateTime startTime;
    private LocalDateTime endTime;

    @PostConstruct
    public void init() {
        startTime = LocalDateTime.now();
        log.info("📅 ========== АГРЕГАТОР ДНЕВНЫХ СВЕЧЕЙ (АКЦИИ) ==========");
        log.info("📅 Started at: {}", startTime.format(DateTimeFormatter.ofPattern("yyyy-MM-dd HH:mm:ss.SSS")));
        log.info("📋 Input topic: {}", INPUT_TOPIC);
        log.info("📤 Output topic: {}", OUTPUT_TOPIC);

        startStreams();
    }

    private void startStreams() {
        Properties props = new Properties();
        String appId = "stocks-daily-candle-aggregator-" + System.currentTimeMillis();
        props.put(StreamsConfig.APPLICATION_ID_CONFIG, appId);
        props.put(StreamsConfig.BOOTSTRAP_SERVERS_CONFIG, bootstrapServers);
        props.put(StreamsConfig.DEFAULT_KEY_SERDE_CLASS_CONFIG, Serdes.String().getClass());
        props.put(StreamsConfig.DEFAULT_VALUE_SERDE_CLASS_CONFIG, Serdes.String().getClass());
        props.put(StreamsConfig.COMMIT_INTERVAL_MS_CONFIG, 5000);
        props.put(StreamsConfig.NUM_STREAM_THREADS_CONFIG, 2);

        // Читаем с самого начала топика
        props.put(ConsumerConfig.AUTO_OFFSET_RESET_CONFIG, "earliest");

        StreamsBuilder builder = new StreamsBuilder();

        // Читаем поток минутных свечей акций
        KStream<String, String> minuteStream = builder.stream(INPUT_TOPIC,
                Consumed.with(Serdes.String(), Serdes.String())
                        .withOffsetResetPolicy(Topology.AutoOffsetReset.EARLIEST));

        // Группируем по символу и дню (ключ = symbol_date)
        KGroupedStream<String, String> groupedBySymbolAndDay = minuteStream
                .selectKey((key, value) -> extractKey(value))
                .groupByKey(Grouped.with(Serdes.String(), Serdes.String()));

        // Агрегируем в дневные свечи
        KTable<String, String> dailyCandles = groupedBySymbolAndDay
                .aggregate(
                        () -> "{}",
                        (key, minuteCandle, aggregate) -> aggregateDailyCandle(aggregate, minuteCandle),
                        Materialized.with(Serdes.String(), Serdes.String())
                );

        // Отправляем дневные свечи в выходной топик
        dailyCandles.toStream().to(OUTPUT_TOPIC, Produced.with(Serdes.String(), Serdes.String()));

        // Считаем статистику
        minuteStream.foreach((key, value) -> {
            long processed = messagesProcessed.incrementAndGet();

            String symbol = extractSymbol(value);
            symbolsProcessed.merge(symbol, 1, Integer::sum);

            if (processed % 100000 == 0) {
                log.info("📊 Progress: {} messages processed, {} daily candles created, {} symbols",
                        String.format("%,d", processed),
                        String.format("%,d", dailyCandlesCreated.get()),
                        symbolsProcessed.size());
            }
        });

        Topology topology = builder.build();
        log.info("🔧 Topology: {}", topology.describe());

        kafkaStreams = new KafkaStreams(topology, props);

        kafkaStreams.setStateListener((newState, oldState) -> {
            log.info("📊 Streams state changed: {} -> {}", oldState, newState);
            if (newState == KafkaStreams.State.RUNNING) {
                log.info("✅ Stocks aggregator is running");
            }
        });

        kafkaStreams.start();
        log.info("🚀 Stocks aggregator started with ID: {}", appId);
    }

    /**
     * Извлекает ключ для группировки: symbol_дата
     */
    private String extractKey(String minuteCandle) {
        try {
            JsonNode json = objectMapper.readTree(minuteCandle);
            String symbol = json.has("symbol") ? json.get("symbol").asText() : "UNKNOWN";
            String date = extractDateFromCandle(json);
            return symbol + "_" + date;
        } catch (Exception e) {
            return "UNKNOWN_UNKNOWN";
        }
    }

    /**
     * Извлекает символ из сообщения
     */
    private String extractSymbol(String minuteCandle) {
        try {
            JsonNode json = objectMapper.readTree(minuteCandle);
            return json.has("symbol") ? json.get("symbol").asText() : "UNKNOWN";
        } catch (Exception e) {
            return "UNKNOWN";
        }
    }

    /**
     * Извлекает дату из свечи (из поля begin)
     */
    private String extractDateFromCandle(JsonNode minuteJson) {
        try {
            if (minuteJson.has("begin")) {
                String begin = minuteJson.get("begin").asText();
                // Формат: "2025-04-15 10:00:00" -> "2025-04-15"
                return begin.substring(0, 10);
            }
        } catch (Exception e) {
            // ignore
        }
        return LocalDate.now().toString();
    }

    /**
     * Агрегирует минутную свечу в дневную
     */
    private String aggregateDailyCandle(String aggregate, String minuteCandle) {
        try {
            JsonNode minuteJson = objectMapper.readTree(minuteCandle);

            if (!minuteJson.has("high") || !minuteJson.has("low") || !minuteJson.has("close")) {
                return aggregate;
            }

            BigDecimal high = new BigDecimal(minuteJson.get("high").asText());
            BigDecimal low = new BigDecimal(minuteJson.get("low").asText());
            BigDecimal close = new BigDecimal(minuteJson.get("close").asText());
            long volume = minuteJson.has("volume") ? minuteJson.get("volume").asLong() : 0;
            BigDecimal open = minuteJson.has("open") ? new BigDecimal(minuteJson.get("open").asText()) : close;

            String date = extractDateFromCandle(minuteJson);

            // Если агрегат пустой — создаём новую дневную свечу
            if (aggregate.equals("{}")) {
                dailyCandlesCreated.incrementAndGet();
                ObjectNode daily = objectMapper.createObjectNode();
                daily.put("open", open);
                daily.put("high", high);
                daily.put("low", low);
                daily.put("close", close);
                daily.put("volume", volume);
                daily.put("date", date);
                daily.put("candles_count", 1);
                daily.put("symbol", extractSymbol(objectMapper.writeValueAsString(minuteJson)));
                return objectMapper.writeValueAsString(daily);
            }

            // Обновляем существующую дневную свечу
            JsonNode dailyJson = objectMapper.readTree(aggregate);
            ObjectNode daily = (ObjectNode) dailyJson;

            BigDecimal currentHigh = new BigDecimal(daily.get("high").asText());
            BigDecimal currentLow = new BigDecimal(daily.get("low").asText());
            long currentVolume = daily.has("volume") ? daily.get("volume").asLong() : 0;
            int currentCount = daily.has("candles_count") ? daily.get("candles_count").asInt() : 0;

            if (high.compareTo(currentHigh) > 0) daily.put("high", high);
            if (low.compareTo(currentLow) < 0) daily.put("low", low);
            daily.put("close", close);
            daily.put("volume", currentVolume + volume);
            daily.put("candles_count", currentCount + 1);

            return objectMapper.writeValueAsString(daily);

        } catch (Exception e) {
            log.debug("Error aggregating candle: {}", e.getMessage());
            return aggregate;
        }
    }

    @PreDestroy
    public void shutdown() {
        log.info("🛑 Shutting down Stocks aggregator...");
        endTime = LocalDateTime.now();

        if (kafkaStreams != null) {
            try {
                kafkaStreams.close(Duration.ofSeconds(30));
            } catch (Exception e) {
                log.error("Error closing streams: {}", e.getMessage());
            }
        }

        saveReport();
        printReport();

        log.info("🏁 Конец агрегации акций");
    }

    private void saveReport() {
        try {
            new File("logs").mkdirs();
            try (PrintWriter writer = new PrintWriter(new FileWriter(REPORT_FILE, false))) {
                String separator = "=".repeat(80);

                writer.println(separator);
                writer.println("📅 АГРЕГАТОР АКЦИЙ - ОТЧЁТ");
                writer.println(separator);
                writer.println("📅 Отчёт создан: " + LocalDateTime.now().format(DateTimeFormatter.ofPattern("yyyy-MM-dd HH:mm:ss")));
                writer.println();
                writer.println("📊 СТАТИСТИКА:");
                writer.println("   📨 Обработано сообщений:   " + String.format("%,d", messagesProcessed.get()));
                writer.println("   📅 Создано дневных свечей: " + String.format("%,d", dailyCandlesCreated.get()));
                writer.println("   🏢 Уникальных символов:    " + symbolsProcessed.size());
                writer.println();
                writer.println("⏱️ ВРЕМЯ ВЫПОЛНЕНИЯ:");
                writer.println("   📅 Начало:   " + startTime.format(DateTimeFormatter.ofPattern("yyyy-MM-dd HH:mm:ss.SSS")));
                writer.println("   📅 Окончание: " + endTime.format(DateTimeFormatter.ofPattern("yyyy-MM-dd HH:mm:ss.SSS")));
                if (startTime != null && endTime != null) {
                    Duration duration = Duration.between(startTime, endTime);
                    writer.println("   ⏱️ Длительность: " + duration.toMillis() + " ms (" + duration.getSeconds() + " сек)");
                }
                writer.println();
                writer.println("📤 ВХОДНОЙ ТОПИК:   " + INPUT_TOPIC);
                writer.println("📤 ВЫХОДНОЙ ТОПИК:  " + OUTPUT_TOPIC);
                writer.println(separator);
                writer.flush();
            }
        } catch (Exception e) {
            log.error("Failed to save report: {}", e.getMessage());
        }
    }

    private void printReport() {
        String separator = "=".repeat(80);
        log.info(separator);
        log.info("📅 АГРЕГАЦИЯ АКЦИЙ ЗАВЕРШЕНА");
        log.info(separator);
        log.info("   📨 Обработано сообщений:   {}", String.format("%,d", messagesProcessed.get()));
        log.info("   📅 Создано дневных свечей: {}", String.format("%,d", dailyCandlesCreated.get()));
        log.info("   🏢 Уникальных символов:    {}", symbolsProcessed.size());
        log.info("   📤 Выходной топик:         {}", OUTPUT_TOPIC);
        if (startTime != null && endTime != null) {
            Duration duration = Duration.between(startTime, endTime);
            log.info("   ⏱️ Длительность: {} ms ({} сек)", duration.toMillis(), duration.getSeconds());
        }
        log.info("   💾 Отчёт сохранён: {}", Paths.get(REPORT_FILE).toAbsolutePath());
        log.info(separator);
    }
}