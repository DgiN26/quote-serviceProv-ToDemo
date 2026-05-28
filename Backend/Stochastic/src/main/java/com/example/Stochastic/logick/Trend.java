package com.example.Stochastic.logick;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.databind.node.ObjectNode;
import org.apache.kafka.clients.consumer.ConsumerConfig;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.clients.consumer.ConsumerRecords;
import org.apache.kafka.clients.consumer.KafkaConsumer;
import org.apache.kafka.clients.producer.KafkaProducer;
import org.apache.kafka.clients.producer.ProducerConfig;
import org.apache.kafka.clients.producer.ProducerRecord;
import org.apache.kafka.common.serialization.StringDeserializer;
import org.apache.kafka.common.serialization.StringSerializer;

import java.math.BigDecimal;
import java.math.RoundingMode;
import java.time.Duration;
import java.util.*;

/**
 * Trend — определяет недельный тренд по классической формуле Мерфи.
 *
 * КЛАССИЧЕСКАЯ ФОРМУЛА:
 *   trend = close > SMA(close, trend_period) ? "BULLISH" : "BEARISH"
 *
 * PRO РЕЖИМ:
 *   Может использовать EMA вместо SMA
 *
 * ВХОД:  {userId}_weekly_candles
 * ВЫХОД: {userId}_trend
 */
public class Trend {

    private final ObjectMapper objectMapper = new ObjectMapper();

    // Конфигурация (задаётся через setter'ы)
    private String bootstrapServers;
    private String inputTopic;
    private String outputTopic;
    private Map<String, Object> classicParams;
    private Map<String, Object> proParams;
    private boolean proEnabled;

    // Setters
    public void setBootstrapServers(String bootstrapServers) { this.bootstrapServers = bootstrapServers; }
    public void setInputTopic(String inputTopic) { this.inputTopic = inputTopic; }
    public void setOutputTopic(String outputTopic) { this.outputTopic = outputTopic; }
    public void setClassicParams(Map<String, Object> classicParams) { this.classicParams = classicParams; }
    public void setProParams(Map<String, Object> proParams) { this.proParams = proParams; }
    public void setProEnabled(boolean proEnabled) { this.proEnabled = proEnabled; }

    /**
     * Запускает расчёт трендов.
     */
    public void calculate() {
        System.out.println("📈 ========== TREND: РАСЧЁТ ТРЕНДОВ ==========");
        System.out.println("📋 Input:  " + inputTopic);
        System.out.println("📤 Output: " + outputTopic);

        // Извлекаем параметры
        int trendPeriod = getIntParam(classicParams, "trend_period", 4);
        String smoothingType = proEnabled ? getStringParam(proParams, "trend_smoothing", "SMA") : "SMA";

        System.out.println("⚙️  Параметры: period=" + trendPeriod + ", smoothing=" + smoothingType);

        // Загружаем недельные свечи
        Map<String, List<WeeklyCandle>> weeklyData = loadWeeklyCandles();
        System.out.println("   📥 Загружено символов: " + weeklyData.size());

        int signalsWritten = 0;

        // Рассчитываем тренд для каждого символа
        try (KafkaProducer<String, String> producer = createProducer()) {

            for (Map.Entry<String, List<WeeklyCandle>> entry : weeklyData.entrySet()) {
                String symbol = entry.getKey();
                List<WeeklyCandle> candles = entry.getValue();

                // Сортируем по дате
                candles.sort(Comparator.comparing(c -> c.weekEndDate));

                for (int i = trendPeriod - 1; i < candles.size(); i++) {
                    String trend = calculateTrend(candles, i, trendPeriod, smoothingType);

                    ObjectNode signal = objectMapper.createObjectNode();
                    signal.put("symbol", symbol);
                    signal.put("week_end_date", candles.get(i).weekEndDate);
                    signal.put("trend", trend);
                    signal.put("close", candles.get(i).close);

                    String json = objectMapper.writeValueAsString(signal);
                    producer.send(new ProducerRecord<>(outputTopic, symbol, json));
                    signalsWritten++;
                }
            }
        } catch (Exception e) {
            System.err.println("❌ Ошибка при расчёте трендов: " + e.getMessage());
        }

        System.out.println("   ✅ Записано сигналов: " + formatNumber(signalsWritten));
    }

    /**
     * Рассчитывает тренд для индекса i на основе предыдущих свечей.
     */
    private String calculateTrend(List<WeeklyCandle> candles, int currentIndex, int period, String smoothingType) {
        BigDecimal close = candles.get(currentIndex).close;

        // Собираем предыдущие period свечей (включая текущую)
        List<BigDecimal> periodCloses = new ArrayList<>();
        for (int j = Math.max(0, currentIndex - period + 1); j <= currentIndex; j++) {
            periodCloses.add(candles.get(j).close);
        }

        BigDecimal average;
        if ("EMA".equalsIgnoreCase(smoothingType)) {
            average = calculateEMA(periodCloses);
        } else {
            average = calculateSMA(periodCloses);
        }

        if (close.compareTo(average) > 0) {
            return "BULLISH";
        } else if (close.compareTo(average) < 0) {
            return "BEARISH";
        } else {
            return "NEUTRAL";
        }
    }

    private BigDecimal calculateSMA(List<BigDecimal> values) {
        BigDecimal sum = BigDecimal.ZERO;
        for (BigDecimal v : values) {
            sum = sum.add(v);
        }
        return sum.divide(new BigDecimal(values.size()), 2, RoundingMode.HALF_UP);
    }

    private BigDecimal calculateEMA(List<BigDecimal> values) {
        double multiplier = 2.0 / (values.size() + 1);
        BigDecimal ema = values.get(0);
        for (int i = 1; i < values.size(); i++) {
            ema = values.get(i).multiply(BigDecimal.valueOf(multiplier))
                    .add(ema.multiply(BigDecimal.valueOf(1 - multiplier)));
        }
        return ema;
    }

    private Map<String, List<WeeklyCandle>> loadWeeklyCandles() {
        Map<String, List<WeeklyCandle>> data = new HashMap<>();
        Properties props = createConsumerProperties("trend-loader-" + System.currentTimeMillis());

        try (KafkaConsumer<String, String> consumer = new KafkaConsumer<>(props)) {
            consumer.subscribe(Collections.singletonList(inputTopic));

            int emptyPolls = 0;
            while (emptyPolls < 10) {
                ConsumerRecords<String, String> records = consumer.poll(Duration.ofSeconds(2));
                if (records.isEmpty()) {
                    emptyPolls++;
                    continue;
                }
                emptyPolls = 0;

                for (ConsumerRecord<String, String> record : records) {
                    try {
                        JsonNode json = objectMapper.readTree(record.value());
                        String symbol = json.get("symbol").asText();
                        String date = json.has("week_end_date") ? json.get("week_end_date").asText() : json.get("date").asText();
                        BigDecimal close = new BigDecimal(json.get("close").asText());

                        WeeklyCandle candle = new WeeklyCandle();
                        candle.symbol = symbol;
                        candle.weekEndDate = date;
                        candle.close = close;

                        data.computeIfAbsent(symbol, k -> new ArrayList<>()).add(candle);
                    } catch (Exception ignored) {}
                }
            }
        }
        return data;
    }

    private Properties createConsumerProperties(String groupId) {
        Properties props = new Properties();
        props.put(ConsumerConfig.BOOTSTRAP_SERVERS_CONFIG, bootstrapServers);
        props.put(ConsumerConfig.GROUP_ID_CONFIG, groupId);
        props.put(ConsumerConfig.KEY_DESERIALIZER_CLASS_CONFIG, StringDeserializer.class.getName());
        props.put(ConsumerConfig.VALUE_DESERIALIZER_CLASS_CONFIG, StringDeserializer.class.getName());
        props.put(ConsumerConfig.AUTO_OFFSET_RESET_CONFIG, "earliest");
        props.put(ConsumerConfig.ENABLE_AUTO_COMMIT_CONFIG, "true");
        return props;
    }

    private KafkaProducer<String, String> createProducer() {
        Properties props = new Properties();
        props.put(ProducerConfig.BOOTSTRAP_SERVERS_CONFIG, bootstrapServers);
        props.put(ProducerConfig.KEY_SERIALIZER_CLASS_CONFIG, StringSerializer.class.getName());
        props.put(ProducerConfig.VALUE_SERIALIZER_CLASS_CONFIG, StringSerializer.class.getName());
        props.put(ProducerConfig.ACKS_CONFIG, "1");
        return new KafkaProducer<>(props);
    }

    // Вспомогательные методы
    private int getIntParam(Map<String, Object> params, String key, int defaultValue) {
        if (params == null || !params.containsKey(key)) return defaultValue;
        Object value = params.get(key);
        if (value instanceof Number) return ((Number) value).intValue();
        try { return Integer.parseInt(value.toString()); } catch (NumberFormatException e) { return defaultValue; }
    }

    private String getStringParam(Map<String, Object> params, String key, String defaultValue) {
        if (params == null || !params.containsKey(key)) return defaultValue;
        return params.get(key).toString();
    }

    private String formatNumber(long number) {
        return String.format("%,d", number);
    }

    // Внутренний класс
    private static class WeeklyCandle {
        String symbol;
        String weekEndDate;
        BigDecimal close;
    }
}