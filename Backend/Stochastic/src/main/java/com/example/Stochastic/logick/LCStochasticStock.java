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
import java.time.Duration;
import java.util.*;

/**
 * LCStochasticStock — ищет ДИВЕРГЕНЦИИ между ценой и Стохастиком.
 *
 * КЛАССИЧЕСКАЯ ФОРМУЛА ПО МЕРФИ:
 *   Бычья дивергенция:
 *     Цена делает БОЛЕЕ НИЗКИЙ минимум
 *     Осциллятор (%D) делает БОЛЕЕ ВЫСОКИЙ минимум
 *
 *   Медвежья дивергенция:
 *     Цена делает БОЛЕЕ ВЫСОКИЙ максимум
 *     Осциллятор (%D) делает БОЛЕЕ НИЗКИЙ максимум
 *
 * PRO РЕЖИМ:
 *   hidden_divergence — поиск скрытых дивергенций
 *
 * ВХОД:  {userId}_daily_candles
 * ВЫХОД: {userId}_divergence
 */
public class LCStochasticStock {

    private final ObjectMapper objectMapper = new ObjectMapper();

    // Конфигурация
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
     * Запускает поиск дивергенций.
     */
    public void calculate() {
        System.out.println("🔍 ========== LC: ПОИСК ДИВЕРГЕНЦИЙ ==========");
        System.out.println("📋 Input:  " + inputTopic);
        System.out.println("📤 Output: " + outputTopic);

        // Извлекаем параметры
        int kPeriod = getIntParam(classicParams, "k_period", 14);
        int divergenceLookback = getIntParam(classicParams, "divergence_lookback", 20);
        boolean hiddenDivergence = proEnabled && getBooleanParam(proParams, "hidden_divergence", false);

        System.out.println("⚙️  Параметры: K=" + kPeriod + ", lookback=" + divergenceLookback
                + ", hidden=" + hiddenDivergence);

        // Загружаем дневные свечи
        Map<String, DailyHistory> dailyData = loadDailyCandles();
        System.out.println("   📥 Загружено символов: " + dailyData.size());

        int signalsWritten = 0;

        try (KafkaProducer<String, String> producer = createProducer()) {

            for (Map.Entry<String, DailyHistory> entry : dailyData.entrySet()) {
                String symbol = entry.getKey();
                DailyHistory history = entry.getValue();

                // Рассчитываем %D для поиска дивергенций
                List<BigDecimal> dValues = calculateSlowD(history, kPeriod);

                for (int i = kPeriod + divergenceLookback; i < history.prices.size(); i++) {
                    String divergence = findDivergence(history, dValues, i, kPeriod, divergenceLookback, hiddenDivergence);

                    String date = history.dates.get(i);

                    ObjectNode signal = objectMapper.createObjectNode();
                    signal.put("symbol", symbol);
                    signal.put("date", date);
                    signal.put("divergence", divergence);

                    String json = objectMapper.writeValueAsString(signal);
                    producer.send(new ProducerRecord<>(outputTopic, symbol, json));
                    signalsWritten++;
                }
            }
        } catch (Exception e) {
            System.err.println("❌ Ошибка при поиске дивергенций: " + e.getMessage());
        }

        System.out.println("   ✅ Записано сигналов: " + formatNumber(signalsWritten));
    }

    /**
     * Рассчитывает %D (SMA от %K).
     */
    private List<BigDecimal> calculateSlowD(DailyHistory data, int kPeriod) {
        List<BigDecimal> kList = new ArrayList<>();

        for (int i = 0; i < data.prices.size(); i++) {
            if (i < kPeriod - 1) {
                kList.add(BigDecimal.ZERO);
                continue;
            }

            int startIdx = i - kPeriod + 1;
            BigDecimal minLow = data.lows.get(startIdx);
            BigDecimal maxHigh = data.highs.get(startIdx);

            for (int j = startIdx + 1; j <= i; j++) {
                if (data.lows.get(j).compareTo(minLow) < 0) minLow = data.lows.get(j);
                if (data.highs.get(j).compareTo(maxHigh) > 0) maxHigh = data.highs.get(j);
            }

            BigDecimal range = maxHigh.subtract(minLow);
            if (range.compareTo(BigDecimal.ZERO) == 0) {
                kList.add(BigDecimal.valueOf(50));
            } else {
                kList.add(data.prices.get(i).subtract(minLow)
                        .divide(range, 6, java.math.RoundingMode.HALF_UP)
                        .multiply(BigDecimal.valueOf(100)));
            }
        }

        // SMA 3 от %K = %D
        List<BigDecimal> dList = new ArrayList<>();
        for (int i = 0; i < 2; i++) dList.add(BigDecimal.ZERO);
        for (int i = 2; i < kList.size(); i++) {
            BigDecimal sum = kList.get(i).add(kList.get(i - 1)).add(kList.get(i - 2));
            dList.add(sum.divide(new BigDecimal(3), 4, java.math.RoundingMode.HALF_UP));
        }
        return dList;
    }

    /**
     * КЛАССИЧЕСКИЙ поиск дивергенций по Мерфи.
     */
    private String findDivergence(DailyHistory data, List<BigDecimal> dList, int currentIndex,
                                  int kPeriod, int lookback, boolean hiddenDivergence) {
        int lookbackStart = Math.max(kPeriod, currentIndex - lookback);

        // Бычья дивергенция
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

        if (prevPriceLowIndex >= 0 && priceLowIndex >= 0
                && priceLowIndex < dList.size() && prevPriceLowIndex < dList.size()) {

            if (!hiddenDivergence) {
                // КЛАССИЧЕСКАЯ бычья: цена ниже, %D выше
                if (minPrice.compareTo(prevMinPrice) < 0
                        && dList.get(priceLowIndex).compareTo(dList.get(prevPriceLowIndex)) > 0) {
                    return "BULLISH";
                }
            } else {
                // СКРЫТАЯ бычья: цена выше, %D ниже
                if (minPrice.compareTo(prevMinPrice) > 0
                        && dList.get(priceLowIndex).compareTo(dList.get(prevPriceLowIndex)) < 0) {
                    return "BULLISH";
                }
            }
        }

        // Медвежья дивергенция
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

        if (prevPriceHighIndex >= 0 && priceHighIndex >= 0
                && priceHighIndex < dList.size() && prevPriceHighIndex < dList.size()) {

            if (!hiddenDivergence) {
                // КЛАССИЧЕСКАЯ медвежья: цена выше, %D ниже
                if (maxPrice.compareTo(prevMaxPrice) > 0
                        && dList.get(priceHighIndex).compareTo(dList.get(prevPriceHighIndex)) < 0) {
                    return "BEARISH";
                }
            } else {
                // СКРЫТАЯ медвежья: цена ниже, %D выше
                if (maxPrice.compareTo(prevMaxPrice) < 0
                        && dList.get(priceHighIndex).compareTo(dList.get(prevPriceHighIndex)) > 0) {
                    return "BEARISH";
                }
            }
        }

        return "NONE";
    }

    private Map<String, DailyHistory> loadDailyCandles() {
        Map<String, DailyHistory> data = new HashMap<>();
        Properties props = createConsumerProperties("lc-loader-" + System.currentTimeMillis());

        try (KafkaConsumer<String, String> consumer = new KafkaConsumer<>(props)) {
            consumer.subscribe(Collections.singletonList(inputTopic));

            int emptyPolls = 0;
            while (emptyPolls < 10) {
                ConsumerRecords<String, String> records = consumer.poll(Duration.ofSeconds(2));
                if (records.isEmpty()) { emptyPolls++; continue; }
                emptyPolls = 0;

                for (ConsumerRecord<String, String> record : records) {
                    try {
                        JsonNode json = objectMapper.readTree(record.value());
                        String symbol = json.get("symbol").asText();
                        String date = json.get("date").asText();
                        BigDecimal close = new BigDecimal(json.get("close").asText());
                        BigDecimal high = new BigDecimal(json.get("high").asText());
                        BigDecimal low = new BigDecimal(json.get("low").asText());

                        DailyHistory history = data.computeIfAbsent(symbol, k -> new DailyHistory());
                        history.dates.add(date);
                        history.prices.add(close);
                        history.highs.add(high);
                        history.lows.add(low);
                    } catch (Exception ignored) {}
                }
            }
        }

        // Сортируем
        for (DailyHistory h : data.values()) {
            List<Integer> indices = new ArrayList<>();
            for (int i = 0; i < h.dates.size(); i++) indices.add(i);
            indices.sort(Comparator.comparing(h.dates::get));

            List<BigDecimal> sortedPrices = new ArrayList<>();
            List<BigDecimal> sortedHighs = new ArrayList<>();
            List<BigDecimal> sortedLows = new ArrayList<>();
            List<String> sortedDates = new ArrayList<>();
            for (int idx : indices) {
                sortedPrices.add(h.prices.get(idx));
                sortedHighs.add(h.highs.get(idx));
                sortedLows.add(h.lows.get(idx));
                sortedDates.add(h.dates.get(idx));
            }
            h.prices = sortedPrices;
            h.highs = sortedHighs;
            h.lows = sortedLows;
            h.dates = sortedDates;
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

    private boolean getBooleanParam(Map<String, Object> params, String key, boolean defaultValue) {
        if (params == null || !params.containsKey(key)) return defaultValue;
        Object value = params.get(key);
        if (value instanceof Boolean) return (Boolean) value;
        return Boolean.parseBoolean(value.toString());
    }

    private String formatNumber(long number) {
        return String.format("%,d", number);
    }

    // Внутренний класс
    private static class DailyHistory {
        List<BigDecimal> prices = new ArrayList<>();
        List<String> dates = new ArrayList<>();
        List<BigDecimal> highs = new ArrayList<>();
        List<BigDecimal> lows = new ArrayList<>();
    }
}