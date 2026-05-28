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
import java.time.temporal.IsoFields;
import java.util.*;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicLong;

/**
 * Агрегатор недельных свечей из дневных.
 */
public class StockWeeklyCandleAggregator {

    private final ObjectMapper objectMapper = new ObjectMapper();

    private String bootstrapServers;
    private String inputTopic;
    private String outputTopic;
    private int partitions = 1;
    private short replicationFactor = 1;

    private final AtomicLong dailyProcessed = new AtomicLong(0);
    private final AtomicLong weeklyCreated = new AtomicLong(0);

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
     * Запускает агрегацию недельных свечей.
     */
    public void aggregate() {
        System.out.println("📅 ========== АГРЕГАТОР НЕДЕЛЬНЫХ СВЕЧЕЙ ==========");
        System.out.println("📋 Input topic: " + inputTopic);
        System.out.println("📤 Output topic: " + outputTopic);

        LocalDateTime startTime = LocalDateTime.now();

        try {
            ensureTopicExists();

            Properties props = new Properties();
            String appId = "weekly-agg-" + outputTopic + "-" + System.currentTimeMillis();
            props.put(StreamsConfig.APPLICATION_ID_CONFIG, appId);
            props.put(StreamsConfig.BOOTSTRAP_SERVERS_CONFIG, bootstrapServers);
            props.put(StreamsConfig.DEFAULT_KEY_SERDE_CLASS_CONFIG, Serdes.String().getClass());
            props.put(StreamsConfig.DEFAULT_VALUE_SERDE_CLASS_CONFIG, Serdes.String().getClass());
            props.put(StreamsConfig.COMMIT_INTERVAL_MS_CONFIG, 5000);
            props.put(StreamsConfig.NUM_STREAM_THREADS_CONFIG, 1);

            StreamsBuilder builder = new StreamsBuilder();

            KStream<String, String> dailyStream = builder.stream(inputTopic,
                    Consumed.with(Serdes.String(), Serdes.String()));

            KGroupedStream<String, String> groupedBySymbolAndWeek = dailyStream
                    .selectKey((key, value) -> extractWeekKey(value))
                    .groupByKey(Grouped.with(Serdes.String(), Serdes.String()));

            KTable<String, String> weeklyCandles = groupedBySymbolAndWeek
                    .aggregate(
                            () -> "{}",
                            (key, dailyCandle, aggregate) -> aggregateCandle(aggregate, dailyCandle),
                            Materialized.with(Serdes.String(), Serdes.String())
                    );

            weeklyCandles.toStream().to(outputTopic, Produced.with(Serdes.String(), Serdes.String()));

            dailyStream.foreach((key, value) -> {
                long processed = dailyProcessed.incrementAndGet();
                if (processed % 10000 == 0) {
                    System.out.println("📊 Обработано дневных: " + formatNumber(processed)
                            + ", недельных: " + formatNumber(weeklyCreated.get()));
                }
            });

            Topology topology = builder.build();
            KafkaStreams streams = new KafkaStreams(topology, props);
            streams.start();

            // Ждём завершения
            long lastCount = 0;
            int stableCount = 0;
            while (stableCount < 10) {
                Thread.sleep(2000);
                long current = dailyProcessed.get();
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
            System.out.println("✅ Агрегация завершена: " + formatNumber(dailyProcessed.get())
                    + " дневных, " + formatNumber(weeklyCreated.get()) + " недельных свечей");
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
                admin.deleteTopics(Collections.singletonList(outputTopic)).all().get(10, TimeUnit.SECONDS);
                Thread.sleep(2000);
            }

            NewTopic newTopic = new NewTopic(outputTopic, partitions, replicationFactor);
            admin.createTopics(Collections.singletonList(newTopic)).all().get(10, TimeUnit.SECONDS);
            Thread.sleep(2000);

        } catch (Exception e) {
            System.err.println("   ⚠️ Ошибка при создании топика: " + e.getMessage());
        }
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

    private String aggregateCandle(String aggregate, String dailyCandle) {
        try {
            JsonNode dailyJson = objectMapper.readTree(dailyCandle);

            if (!dailyJson.has("open") || !dailyJson.has("high")
                    || !dailyJson.has("low") || !dailyJson.has("close")) {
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
            return aggregate;
        }
    }

    private String formatNumber(long number) {
        return String.format("%,d", number);
    }
}