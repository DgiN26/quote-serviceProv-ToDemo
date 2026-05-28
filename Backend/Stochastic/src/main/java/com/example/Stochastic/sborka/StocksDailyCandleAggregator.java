package com.example.Stochastic.sborka;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.databind.node.ObjectNode;
import org.apache.kafka.clients.admin.AdminClient;
import org.apache.kafka.clients.admin.AdminClientConfig;
import org.apache.kafka.clients.admin.NewTopic;
import org.apache.kafka.common.serialization.Serdes;
import org.apache.kafka.streams.KafkaStreams;
import org.apache.kafka.streams.StreamsBuilder;
import org.apache.kafka.streams.StreamsConfig;
import org.apache.kafka.streams.Topology;
import org.apache.kafka.streams.kstream.*;

import java.math.BigDecimal;
import java.time.Duration;
import java.time.LocalDate;
import java.time.LocalDateTime;
import java.time.format.DateTimeFormatter;
import java.util.*;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicLong;

/**
 * Агрегатор минутных свечей в дневные.
 * Использует Kafka Streams для агрегации.
 */
public class StocksDailyCandleAggregator {

    private final ObjectMapper objectMapper = new ObjectMapper();
    private static final DateTimeFormatter DATE_FORMATTER =
            DateTimeFormatter.ofPattern("yyyy-MM-dd HH:mm:ss.SSS");

    private String bootstrapServers;
    private String inputTopic;
    private String outputTopic;
    private int partitions = 1;
    private short replicationFactor = 1;

    private final AtomicLong messagesProcessed = new AtomicLong(0);
    private final AtomicLong dailyCandlesCreated = new AtomicLong(0);

    // Setters
    public void setBootstrapServers(String bootstrapServers) {
        this.bootstrapServers = bootstrapServers;
    }

    public void setInputTopic(String inputTopic) {
        this.inputTopic = inputTopic;
    }

    public void setOutputTopic(String outputTopic) {
        this.outputTopic = outputTopic;
    }

    /**
     * Запускает агрегацию через Kafka Streams.
     */
    public void aggregate() {
        System.out.println("📅 ========== АГРЕГАТОР ДНЕВНЫХ СВЕЧЕЙ ==========");
        System.out.println("📋 Input topic: " + inputTopic);
        System.out.println("📤 Output topic: " + outputTopic);

        LocalDateTime startTime = LocalDateTime.now();

        try {
            ensureTopicExists();

            Properties props = new Properties();
            String appId = "daily-agg-" + outputTopic + "-" + System.currentTimeMillis();
            props.put(StreamsConfig.APPLICATION_ID_CONFIG, appId);
            props.put(StreamsConfig.BOOTSTRAP_SERVERS_CONFIG, bootstrapServers);
            props.put(StreamsConfig.DEFAULT_KEY_SERDE_CLASS_CONFIG, Serdes.String().getClass());
            props.put(StreamsConfig.DEFAULT_VALUE_SERDE_CLASS_CONFIG, Serdes.String().getClass());
            props.put(StreamsConfig.COMMIT_INTERVAL_MS_CONFIG, 5000);
            props.put(StreamsConfig.NUM_STREAM_THREADS_CONFIG, 2);

            StreamsBuilder builder = new StreamsBuilder();

            KStream<String, String> minuteStream = builder.stream(inputTopic,
                    Consumed.with(Serdes.String(), Serdes.String()));

            KGroupedStream<String, String> groupedBySymbolAndDay = minuteStream
                    .selectKey((key, value) -> extractKey(value))
                    .groupByKey(Grouped.with(Serdes.String(), Serdes.String()));

            KTable<String, String> dailyCandles = groupedBySymbolAndDay
                    .aggregate(
                            () -> "{}",
                            (key, minuteCandle, aggregate) -> aggregateCandle(aggregate, minuteCandle),
                            Materialized.with(Serdes.String(), Serdes.String())
                    );

            dailyCandles.toStream().to(outputTopic, Produced.with(Serdes.String(), Serdes.String()));

            minuteStream.foreach((key, value) -> {
                long processed = messagesProcessed.incrementAndGet();
                if (processed % 100000 == 0) {
                    System.out.println("📊 Progress: " + formatNumber(processed) + " messages, "
                            + formatNumber(dailyCandlesCreated.get()) + " candles");
                }
            });

            Topology topology = builder.build();
            KafkaStreams streams = new KafkaStreams(topology, props);

            streams.start();

            // Ждём пока обработаются все сообщения
            long lastCount = 0;
            int stableCount = 0;
            while (stableCount < 10) {
                Thread.sleep(2000);
                long current = messagesProcessed.get();
                if (current == lastCount && current > 0) {
                    stableCount++;
                } else {
                    stableCount = 0;
                }
                lastCount = current;
            }

            streams.close(Duration.ofSeconds(30));

            LocalDateTime endTime = LocalDateTime.now();
            long duration = Duration.between(startTime, endTime).toMillis();
            System.out.println("✅ Агрегация завершена: " + formatNumber(messagesProcessed.get())
                    + " сообщений, " + formatNumber(dailyCandlesCreated.get()) + " дневных свечей");
            System.out.println("   ⏱️ Длительность: " + duration + " ms");

        } catch (Exception e) {
            System.err.println("❌ Ошибка при агрегации: " + e.getMessage());
        }
    }

    private void ensureTopicExists() {
        Properties adminProps = new Properties();
        adminProps.put(AdminClientConfig.BOOTSTRAP_SERVERS_CONFIG, bootstrapServers);

        try (AdminClient admin = AdminClient.create(adminProps)) {
            Set<String> existingTopics = admin.listTopics().names().get(10, TimeUnit.SECONDS);

            if (existingTopics.contains(outputTopic)) {
                System.out.println("   📝 Топик " + outputTopic + " уже существует, удаляем...");
                admin.deleteTopics(Collections.singletonList(outputTopic)).all().get(10, TimeUnit.SECONDS);
                Thread.sleep(2000);
            }

            NewTopic newTopic = new NewTopic(outputTopic, partitions, replicationFactor);
            admin.createTopics(Collections.singletonList(newTopic)).all().get(10, TimeUnit.SECONDS);
            System.out.println("   ✅ Топик " + outputTopic + " создан");
            Thread.sleep(2000);

        } catch (Exception e) {
            System.err.println("   ⚠️ Ошибка при создании топика: " + e.getMessage());
        }
    }

    private String extractKey(String minuteCandle) {
        try {
            JsonNode json = objectMapper.readTree(minuteCandle);
            String symbol = json.has("symbol") ? json.get("symbol").asText() : "UNKNOWN";
            String date = extractDate(json);
            return symbol + "_" + date;
        } catch (Exception e) {
            return "UNKNOWN_UNKNOWN";
        }
    }

    private String extractDate(JsonNode json) {
        try {
            if (json.has("begin")) {
                return json.get("begin").asText().substring(0, 10);
            }
        } catch (Exception ignored) {}
        return LocalDate.now().toString();
    }

    private String aggregateCandle(String aggregate, String minuteCandle) {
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
            String date = extractDate(minuteJson);
            String symbol = minuteJson.has("symbol") ? minuteJson.get("symbol").asText() : "UNKNOWN";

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
                daily.put("symbol", symbol);
                return objectMapper.writeValueAsString(daily);
            }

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
            return aggregate;
        }
    }

    private String formatNumber(long number) {
        return String.format("%,d", number);
    }
}