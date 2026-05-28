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
 * Oscelytor — рассчитывает Стохастический осциллятор по классической формуле Мерфи.
 *
 * КЛАССИЧЕСКАЯ ФОРМУЛА:
 *   %K = (close - min_low) / (max_high - min_low) * 100
 *   %D = SMA(%K, d_period)
 *   Slow %K = SMA(%K, slow_percent)
 *
 * PRO РЕЖИМ:
 *   Может использовать EMA вместо SMA для %D и Slow %K
 *
 * ВХОД:  {userId}_daily_candles
 * ВЫХОД: {userId}_oscelytor
 */
public class Oscelytor {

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
     * Запускает расчёт осциллятора.
     */
    public void calculate() {
        System.out.println("📊 ========== OSCELYTOR: РАСЧЁТ ОСЦИЛЛЯТОРА ==========");
        System.out.println("📋 Input:  " + inputTopic);
        System.out.println("📤 Output: " + outputTopic);

        // Извлекаем параметры
        int kPeriod = getIntParam(classicParams, "k_period", 14);
        int dPeriod = getIntParam(classicParams, "d_period", 3);
        int slowPercent = getIntParam(classicParams, "slow_percent", 3);
        double oversold = getDoubleParam(classicParams, "oversold", 20.0);
        double overbought = getDoubleParam(classicParams, "overbought", 80.0);
        String smoothingType = proEnabled ? getStringParam(proParams, "smoothing_type", "SMA") : "SMA";

        System.out.println("⚙️  Параметры: K=" + kPeriod + ", D=" + dPeriod + ", Slow=" + slowPercent
                + ", oversold=" + oversold + ", overbought=" + overbought + ", smoothing=" + smoothingType);

        // Загружаем дневные свечи
        Map<String, DailyHistory> dailyData = loadDailyCandles();
        System.out.println("   📥 Загружено символов: " + dailyData.size());

        int signalsWritten = 0;

        try (KafkaProducer<String, String> producer = createProducer()) {

            for (Map.Entry<String, DailyHistory> entry : dailyData.entrySet()) {
                String symbol = entry.getKey();
                DailyHistory history = entry.getValue();

                int minRequired = kPeriod + dPeriod + slowPercent;
                if (history.prices.size() < minRequired) continue;

                // Рассчитываем быстрый %K
                List<BigDecimal> kList = calculateFastK(history, kPeriod);

                // Рассчитываем %D и Slow %K
                List<BigDecimal> dList = calculateSmoothed(kList, dPeriod, smoothingType);
                List<BigDecimal> slowKList = calculateSmoothed(kList, slowPercent, smoothingType);

                // Для каждого дня пишем сигнал
                for (int i = kPeriod; i < history.prices.size(); i++) {
                    if (i >= slowKList.size() || i >= dList.size()) continue;

                    BigDecimal fastK = kList.get(i);
                    BigDecimal slowK = slowKList.get(i);
                    BigDecimal slowD = dList.get(i);
                    String date = history.dates.get(i);

                    // Определяем зону
                    String zone = "NEUTRAL";
                    if (slowK.compareTo(BigDecimal.valueOf(oversold)) < 0) zone = "OVERSOLD";
                    else if (slowK.compareTo(BigDecimal.valueOf(overbought)) > 0) zone = "OVERBOUGHT";

                    // Пересечения
                    boolean crossedAbove = false;
                    boolean crossedBelow = false;
                    if (i > 0 && i - 1 < slowKList.size()) {
                        BigDecimal prevSlowK = slowKList.get(i - 1);
                        BigDecimal prevSlowD = dList.get(i - 1);
                        crossedAbove = prevSlowK.compareTo(prevSlowD) <= 0 && slowK.compareTo(slowD) > 0;
                        crossedBelow = prevSlowK.compareTo(prevSlowD) >= 0 && slowK.compareTo(slowD) < 0;
                    }

                    ObjectNode signal = objectMapper.createObjectNode();
                    signal.put("symbol", symbol);
                    signal.put("date", date);
                    signal.put("fast_k", fastK);
                    signal.put("slow_k", slowK);
                    signal.put("slow_d", slowD);
                    signal.put("zone", zone);
                    signal.put("crossed_above", crossedAbove);
                    signal.put("crossed_below", crossedBelow);

                    String json = objectMapper.writeValueAsString(signal);
                    producer.send(new ProducerRecord<>(outputTopic, symbol, json));
                    signalsWritten++;
                }
            }
        } catch (Exception e) {
            System.err.println("❌ Ошибка при расчёте осциллятора: " + e.getMessage());
        }

        System.out.println("   ✅ Записано сигналов: " + formatNumber(signalsWritten));
    }

    /**
     * КЛАССИЧЕСКАЯ ФОРМУЛА %K по Мерфи.
     * %K = (close - min_low) / (max_high - min_low) * 100
     */
    private List<BigDecimal> calculateFastK(DailyHistory data, int kPeriod) {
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
     * Сглаживание: SMA (классика) или EMA (pro режим).
     */
    private List<BigDecimal> calculateSmoothed(List<BigDecimal> values, int period, String smoothingType) {
        if ("EMA".equalsIgnoreCase(smoothingType)) {
            return calculateEMA(values, period);
        } else {
            return calculateSMA(values, period);
        }
    }

    private List<BigDecimal> calculateSMA(List<BigDecimal> values, int period) {
        List<BigDecimal> sma = new ArrayList<>();
        if (values == null || values.size() < period) return sma;

        for (int i = 0; i < period - 1; i++) sma.add(BigDecimal.ZERO);

        for (int i = period - 1; i < values.size(); i++) {
            BigDecimal sum = BigDecimal.ZERO;
            for (int j = i - period + 1; j <= i; j++) sum = sum.add(values.get(j));
            sma.add(sum.divide(new BigDecimal(period), 4, RoundingMode.HALF_UP));
        }
        return sma;
    }

    private List<BigDecimal> calculateEMA(List<BigDecimal> values, int period) {
        List<BigDecimal> ema = new ArrayList<>();
        if (values == null || values.size() < period) return ema;

        double multiplier = 2.0 / (period + 1);

        // SMA для первого значения
        BigDecimal sum = BigDecimal.ZERO;
        for (int i = 0; i < period; i++) sum = sum.add(values.get(i));
        BigDecimal previousEMA = sum.divide(new BigDecimal(period), 6, RoundingMode.HALF_UP);

        for (int i = 0; i < period - 1; i++) ema.add(BigDecimal.ZERO);
        ema.add(previousEMA);

        for (int i = period; i < values.size(); i++) {
            BigDecimal currentEMA = values.get(i).multiply(BigDecimal.valueOf(multiplier))
                    .add(previousEMA.multiply(BigDecimal.valueOf(1 - multiplier)));
            ema.add(currentEMA);
            previousEMA = currentEMA;
        }
        return ema;
    }

    private Map<String, DailyHistory> loadDailyCandles() {
        Map<String, DailyHistory> data = new HashMap<>();
        Properties props = createConsumerProperties("oscelytor-loader-" + System.currentTimeMillis());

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

        // Сортируем по дате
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

    private double getDoubleParam(Map<String, Object> params, String key, double defaultValue) {
        if (params == null || !params.containsKey(key)) return defaultValue;
        Object value = params.get(key);
        if (value instanceof Number) return ((Number) value).doubleValue();
        try { return Double.parseDouble(value.toString()); } catch (NumberFormatException e) { return defaultValue; }
    }

    private String getStringParam(Map<String, Object> params, String key, String defaultValue) {
        if (params == null || !params.containsKey(key)) return defaultValue;
        return params.get(key).toString();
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