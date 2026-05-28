package com.example.quote_service.kafka;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.databind.SerializationFeature;
import com.fasterxml.jackson.datatype.jsr310.JavaTimeModule;
import org.apache.kafka.common.serialization.Serdes;
import org.apache.kafka.streams.KafkaStreams;
import org.apache.kafka.streams.StreamsBuilder;
import org.apache.kafka.streams.StreamsConfig;
import org.apache.kafka.streams.Topology;
import org.apache.kafka.streams.kstream.Consumed;
import org.apache.kafka.streams.kstream.KStream;
import org.apache.kafka.streams.kstream.KGroupedStream;
import org.apache.kafka.streams.kstream.KTable;
import org.apache.kafka.streams.kstream.Materialized;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.context.annotation.Profile;
import org.springframework.stereotype.Component;

import jakarta.annotation.PostConstruct;
import jakarta.annotation.PreDestroy;
import java.io.File;
import java.io.FileWriter;
import java.io.PrintWriter;
import java.math.BigDecimal;
import java.math.RoundingMode;
import java.nio.file.Paths;
import java.time.Duration;
import java.time.LocalDateTime;
import java.time.format.DateTimeFormatter;
import java.util.*;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.atomic.AtomicLong;

/**
 * ЭТАП 1: Анализатор уровней (Daily)
 * Профиль: calculate
 *
 * Работает на дневных свечах из топика "daily_candles"
 * Рассчитывает уровни High20/Low20/High55/Low55
 * Сохраняет уровни в файл для последующего использования
 * НЕ ТОРГУЕТ
 */
//@Component
public class LevelsCalculator {

    private static final Logger log = LoggerFactory.getLogger(LevelsCalculator.class);

    private static final String INPUT_TOPIC = "daily_candles";
    private static final String LEVELS_FILE = "logs/levels.json";

    private static final int SYSTEM1_ENTRY = 20;
    private static final int SYSTEM1_EXIT = 10;
    private static final int SYSTEM2_ENTRY = 55;
    private static final int SYSTEM2_EXIT = 20;

    @Value("${spring.kafka.bootstrap-servers:localhost:9092}")
    private String bootstrapServers;

    private final ObjectMapper objectMapper = new ObjectMapper()
            .registerModule(new JavaTimeModule())
            .disable(SerializationFeature.WRITE_DATES_AS_TIMESTAMPS);

    private KafkaStreams kafkaStreams;

    private final AtomicLong messagesProcessed = new AtomicLong(0);
    private final AtomicLong levelsCalculated = new AtomicLong(0);
    private final Map<String, Integer> symbolsProcessed = new ConcurrentHashMap<>();

    // Хранилище уровней
    private final Map<String, TurtleLevels> levelsStore = new ConcurrentHashMap<>();

    private LocalDateTime startTime;
    private LocalDateTime endTime;

    @PostConstruct
    public void init() {
        startTime = LocalDateTime.now();
        log.info("📊 ========== ЭТАП 1: АНАЛИЗАТОР УРОВНЕЙ (DAILY) ==========");
        log.info("📅 Started at: {}", startTime.format(DateTimeFormatter.ofPattern("yyyy-MM-dd HH:mm:ss.SSS")));
        log.info("📋 Input topic: {}", INPUT_TOPIC);
        log.info("💾 Levels file: {}", LEVELS_FILE);
        log.info("⚙️ Parameters: System1 (entry={}, exit={}), System2 (entry={}, exit={})",
                SYSTEM1_ENTRY, SYSTEM1_EXIT, SYSTEM2_ENTRY, SYSTEM2_EXIT);
        log.info("🏷️ Profile: calculate");

        loadLevelsFromFile();
        startStreams();
    }

    private void loadLevelsFromFile() {
        File file = new File(LEVELS_FILE);
        if (file.exists()) {
            try {
                levelsStore.putAll(objectMapper.readValue(file,
                        new com.fasterxml.jackson.core.type.TypeReference<Map<String, TurtleLevels>>() {}));
                log.info("💾 Loaded {} levels from file", levelsStore.size());
            } catch (Exception e) {
                log.warn("Could not load levels from file: {}", e.getMessage());
            }
        } else {
            log.info("💾 No existing levels file found, starting fresh");
        }
    }

    private void saveLevelsToFile() {
        try {
            new File("logs").mkdirs();
            objectMapper.writerWithDefaultPrettyPrinter().writeValue(new File(LEVELS_FILE), levelsStore);
            log.info("💾 Saved {} levels to file", levelsStore.size());
        } catch (Exception e) {
            log.error("Failed to save levels to file: {}", e.getMessage());
        }
    }

    private void startStreams() {
        Properties props = new Properties();
        String appId = "levels-calculator-" + System.currentTimeMillis();
        props.put(StreamsConfig.APPLICATION_ID_CONFIG, appId);
        props.put(StreamsConfig.BOOTSTRAP_SERVERS_CONFIG, bootstrapServers);
        props.put(StreamsConfig.DEFAULT_KEY_SERDE_CLASS_CONFIG, Serdes.String().getClass());
        props.put(StreamsConfig.DEFAULT_VALUE_SERDE_CLASS_CONFIG, Serdes.String().getClass());
        props.put(StreamsConfig.COMMIT_INTERVAL_MS_CONFIG, 10000);
        props.put(StreamsConfig.NUM_STREAM_THREADS_CONFIG, 1);

        StreamsBuilder builder = new StreamsBuilder();

        // Читаем поток дневных свечей
        KStream<String, String> dailyStream = builder.stream(INPUT_TOPIC,
                Consumed.with(Serdes.String(), Serdes.String()));

        // Группируем по символу
        KGroupedStream<String, String> groupedBySymbol = dailyStream
                .selectKey((key, value) -> extractSymbol(value))
                .groupByKey();

        // Агрегируем историю свечей по символу
        KTable<String, String> historyTable = groupedBySymbol
                .aggregate(
                        () -> "[]",
                        (key, dailyCandle, aggregate) -> addToHistory(aggregate, dailyCandle),
                        Materialized.with(Serdes.String(), Serdes.String())
                );

        // Рассчитываем уровни и сохраняем
        historyTable.toStream().foreach((symbol, historyJson) -> {
            calculateAndSaveLevels(symbol, historyJson);
        });

        // Статистика
        dailyStream.foreach((key, value) -> {
            long processed = messagesProcessed.incrementAndGet();
            if (processed % 5000 == 0) {
                log.info("📊 Progress: {} messages, {} levels calculated, {} symbols",
                        String.format("%,d", processed), levelsCalculated.get(), symbolsProcessed.size());
            }
        });

        Topology topology = builder.build();
        log.info("🔧 Topology: {}", topology.describe());

        kafkaStreams = new KafkaStreams(topology, props);

        kafkaStreams.setStateListener((newState, oldState) -> {
            if (newState == KafkaStreams.State.RUNNING) {
                log.info("✅ LevelsCalculator is running");
            }
        });

        kafkaStreams.start();
        log.info("🚀 LevelsCalculator started with ID: {}", appId);
    }

    private String extractSymbol(String dailyCandleJson) {
        try {
            var json = objectMapper.readTree(dailyCandleJson);
            return json.has("symbol") ? json.get("symbol").asText() : "UNKNOWN";
        } catch (Exception e) {
            return "UNKNOWN";
        }
    }

    private String addToHistory(String aggregate, String dailyCandle) {
        try {
            var candle = objectMapper.readTree(dailyCandle);
            String date = candle.has("date") ? candle.get("date").asText() : "";
            BigDecimal close = new BigDecimal(candle.get("close").asText());
            BigDecimal high = new BigDecimal(candle.get("high").asText());
            BigDecimal low = new BigDecimal(candle.get("low").asText());

            Map<String, Object> dailyMap = Map.of(
                    "date", date,
                    "close", close,
                    "high", high,
                    "low", low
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

    private void calculateAndSaveLevels(String symbol, String historyJson) {
        try {
            var array = objectMapper.readTree(historyJson);
            List<DailyCandle> candles = new ArrayList<>();

            for (JsonNode node : array) {
                String date = node.get("date").asText();
                BigDecimal close = new BigDecimal(node.get("close").asText());
                BigDecimal high = new BigDecimal(node.get("high").asText());
                BigDecimal low = new BigDecimal(node.get("low").asText());
                candles.add(new DailyCandle(date, close, high, low));
            }

            if (candles.size() < SYSTEM2_ENTRY) {
                return;
            }

            symbolsProcessed.put(symbol, candles.size());

            // Для каждой даты рассчитываем уровни (для использования на следующий день)
            for (int i = SYSTEM2_ENTRY; i < candles.size(); i++) {
                String currentDate = candles.get(i).date;

                // Берём предыдущие дни (не включая текущий)
                List<BigDecimal> highs = new ArrayList<>();
                List<BigDecimal> lows = new ArrayList<>();
                for (int j = 0; j < i; j++) {
                    highs.add(candles.get(j).high);
                    lows.add(candles.get(j).low);
                }

                TurtleLevels levels = new TurtleLevels();
                levels.date = currentDate;
                levels.symbol = symbol;

                // System 1 (20 дней)
                levels.high20 = getMax(highs, SYSTEM1_ENTRY);
                levels.low20 = getMin(lows, SYSTEM1_ENTRY);
                levels.high20Exit = getMax(highs, SYSTEM1_EXIT);
                levels.low20Exit = getMin(lows, SYSTEM1_EXIT);

                // System 2 (55 дней)
                levels.high55 = getMax(highs, SYSTEM2_ENTRY);
                levels.low55 = getMin(lows, SYSTEM2_ENTRY);
                levels.high55Exit = getMax(highs, SYSTEM2_EXIT);
                levels.low55Exit = getMin(lows, SYSTEM2_EXIT);

                // Сохраняем уровни
                levelsStore.put(symbol + "_" + currentDate, levels);
                levelsCalculated.incrementAndGet();
            }

        } catch (Exception e) {
            log.debug("Error calculating levels for {}: {}", symbol, e.getMessage());
        }
    }

    private BigDecimal getMax(List<BigDecimal> values, int period) {
        if (values.size() < period) return BigDecimal.ZERO;
        int start = values.size() - period;
        BigDecimal max = values.get(start);
        for (int i = start + 1; i < values.size(); i++) {
            if (values.get(i).compareTo(max) > 0) {
                max = values.get(i);
            }
        }
        return max;
    }

    private BigDecimal getMin(List<BigDecimal> values, int period) {
        if (values.size() < period) return BigDecimal.ZERO;
        int start = values.size() - period;
        BigDecimal min = values.get(start);
        for (int i = start + 1; i < values.size(); i++) {
            if (values.get(i).compareTo(min) < 0) {
                min = values.get(i);
            }
        }
        return min;
    }

    @PreDestroy
    public void shutdown() {
        log.info("🛑 Shutting down LevelsCalculator...");
        endTime = LocalDateTime.now();

        if (kafkaStreams != null) {
            try {
                kafkaStreams.close(Duration.ofSeconds(30));
            } catch (Exception e) {
                log.error("Error closing streams: {}", e.getMessage());
            }
        }

        saveLevelsToFile();
        saveReport();
        printReport();

        log.info("📊 Конец анализатора уровней");
    }

    private void saveReport() {
        try {
            new File("logs").mkdirs();
            try (PrintWriter writer = new PrintWriter(new FileWriter("logs/levels_calculator_report.txt", false))) {
                String separator = "=".repeat(80);

                writer.println(separator);
                writer.println("📊 ЭТАП 1: ОТЧЁТ АНАЛИЗАТОРА УРОВНЕЙ");
                writer.println(separator);
                writer.println("📅 Отчёт создан: " + LocalDateTime.now().format(DateTimeFormatter.ofPattern("yyyy-MM-dd HH:mm:ss")));
                writer.println();
                writer.println("📊 СТАТИСТИКА:");
                writer.println("   📨 Обработано сообщений:   " + String.format("%,d", messagesProcessed.get()));
                writer.println("   📐 Рассчитано уровней:     " + String.format("%,d", levelsCalculated.get()));
                writer.println("   🏢 Уникальных символов:    " + symbolsProcessed.size());
                writer.println("   💾 Сохранено уровней:      " + levelsStore.size());
                writer.println();
                writer.println("⚙️ ПАРАМЕТРЫ:");
                writer.println("   System 1: entry=" + SYSTEM1_ENTRY + ", exit=" + SYSTEM1_EXIT);
                writer.println("   System 2: entry=" + SYSTEM2_ENTRY + ", exit=" + SYSTEM2_EXIT);
                writer.println();
                if (startTime != null && endTime != null) {
                    Duration duration = Duration.between(startTime, endTime);
                    writer.println("⏱️ ВРЕМЯ ВЫПОЛНЕНИЯ:");
                    writer.println("   📅 Начало:   " + startTime.format(DateTimeFormatter.ofPattern("yyyy-MM-dd HH:mm:ss.SSS")));
                    writer.println("   📅 Окончание: " + endTime.format(DateTimeFormatter.ofPattern("yyyy-MM-dd HH:mm:ss.SSS")));
                    writer.println("   ⏱️ Длительность: " + duration.toMillis() + " ms (" + duration.getSeconds() + " сек)");
                }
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
        log.info("📊 ЭТАП 1: АНАЛИЗАТОР УРОВНЕЙ ЗАВЕРШЁН");
        log.info(separator);
        log.info("   📨 Обработано сообщений:   {}", String.format("%,d", messagesProcessed.get()));
        log.info("   📐 Рассчитано уровней:     {}", String.format("%,d", levelsCalculated.get()));
        log.info("   🏢 Уникальных символов:    {}", symbolsProcessed.size());
        log.info("   💾 Сохранено уровней:      {}", levelsStore.size());
        if (startTime != null && endTime != null) {
            Duration duration = Duration.between(startTime, endTime);
            log.info("   ⏱️ Длительность: {} ms ({} сек)", duration.toMillis(), duration.getSeconds());
        }
        log.info("   💾 Файл уровней: {}", Paths.get(LEVELS_FILE).toAbsolutePath());
        log.info(separator);
    }

    // ==================== ВНУТРЕННИЕ КЛАССЫ ====================

    public static class TurtleLevels {
        public String symbol;
        public String date;
        public BigDecimal high20 = BigDecimal.ZERO;
        public BigDecimal low20 = BigDecimal.ZERO;
        public BigDecimal high20Exit = BigDecimal.ZERO;
        public BigDecimal low20Exit = BigDecimal.ZERO;
        public BigDecimal high55 = BigDecimal.ZERO;
        public BigDecimal low55 = BigDecimal.ZERO;
        public BigDecimal high55Exit = BigDecimal.ZERO;
        public BigDecimal low55Exit = BigDecimal.ZERO;
    }

    private static class DailyCandle {
        final String date;
        final BigDecimal close;
        final BigDecimal high;
        final BigDecimal low;

        DailyCandle(String date, BigDecimal close, BigDecimal high, BigDecimal low) {
            this.date = date;
            this.close = close;
            this.high = high;
            this.low = low;
        }
    }
}