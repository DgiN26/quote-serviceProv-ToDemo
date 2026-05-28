// Файл: LCBilindjer.java
// Путь: com.example.quote_service.kafka.Bilindjer.LCBilindjer

package com.example.quote_service.kafka.Bilindjer;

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
 * LCBilindjer - Level Calculator для стратегии Полос Боллинджера + ATR
 *
 * ЧТО ЭТОТ КЛАСС ДЕЛАЕТ:
 * - Читает дневные свечи из топика "daily_candles"
 * - Вычисляет для каждого дня: upperBand, middleBand, lowerBand (Полосы Боллинджера)
 * - Вычисляет ATR (Average True Range) за 14 дней
 * - Сохраняет результаты в топик "LCBilindjer"
 *
 * НЕ ДЕЛАЕТ:
 * - Не вычисляет сигналы (это работа MEBilindjer)
 * - Не торгует
 *
 * ЗАПУСКАЕТСЯ ОДИН РАЗ для расчёта уровней, затем @Component можно закомментировать
 */
//@Component  // РАСКОММЕНТИРУЙ ДЛЯ ОДНОКРАТНОГО РАСЧЁТА УРОВНЕЙ, ПОТОМ ЗАКОММЕНТИРУЙ ОБРАТНО!
public class LCBilindjer {

    private static final Logger log = LoggerFactory.getLogger(LCBilindjer.class);

    // ================================================
    // ПАРАМЕТРЫ ПОЛОС БОЛЛИНДЖЕРА (жёстко в коде)
    // ================================================

    private static final int BB_PERIOD = 20;           // Классика: 20 дней для расчёта скользящей средней и стандартного отклонения
    private static final double BB_K = 2.0;            // Классика: 2 стандартных отклонения для ширины полос

    // ПАРАМЕТРЫ ATR (Average True Range)
    private static final int ATR_PERIOD = 14;          // Классика: 14 дней для расчёта ATR

    // ================================================
    // KAFKA КОНФИГУРАЦИЯ
    // ================================================

    private static final String INPUT_TOPIC = "daily_candles";
    private static final String OUTPUT_TOPIC = "LCBilindjer";

    @Value("${spring.kafka.bootstrap-servers:localhost:9092}")
    private String bootstrapServers;

    private final ObjectMapper objectMapper = new ObjectMapper()
            .registerModule(new JavaTimeModule())
            .disable(SerializationFeature.WRITE_DATES_AS_TIMESTAMPS);

    private KafkaStreams kafkaStreams;

    // Хранилище истории для каждого символа
    private final Map<String, BollingerData> historyStore = new ConcurrentHashMap<>();

    private LocalDateTime startTime;
    private LocalDateTime endTime;
    private final AtomicLong levelsCalculated = new AtomicLong(0);
    private final AtomicLong messagesProcessed = new AtomicLong(0);

    @PostConstruct
    public void init() {
        startTime = LocalDateTime.now();
        log.info("📊 ========== LC: ПОЛОСЫ БОЛЛИНДЖЕРА + ATR (BOLLINGER BANDS & ATR) ==========");
        log.info("📅 Started at: {}", startTime.format(DateTimeFormatter.ofPattern("yyyy-MM-dd HH:mm:ss.SSS")));
        log.info("📋 Input topic: {}", INPUT_TOPIC);
        log.info("📤 Output topic: {}", OUTPUT_TOPIC);
        log.info("⚙️ Параметры Боллинджера: PERIOD={}, K={} (классика: 20, 2.0)", BB_PERIOD, BB_K);
        log.info("⚙️ Параметры ATR: PERIOD={} (классика: 14)", ATR_PERIOD);
        log.info("⚠️  ЭТОТ ЗАПУСК - ОДНОКРАТНЫЙ! После завершения закомментируйте @Component");

        ensureTopicExists();
        startStreams();
    }

    /**
     * Проверяет существование выходного топика и создаёт его если нужно
     */
    private void ensureTopicExists() {
        try {
            Properties adminProps = new Properties();
            adminProps.put(AdminClientConfig.BOOTSTRAP_SERVERS_CONFIG, bootstrapServers);

            try (AdminClient admin = AdminClient.create(adminProps)) {
                Set<String> existingTopics = admin.listTopics().names().get(10, TimeUnit.SECONDS);

                if (!existingTopics.contains(OUTPUT_TOPIC)) {
                    log.info("📝 Топик {} не существует, создаю...", OUTPUT_TOPIC);
                    NewTopic newTopic = new NewTopic(OUTPUT_TOPIC, 3, (short) 1);
                    admin.createTopics(Collections.singletonList(newTopic)).all().get(10, TimeUnit.SECONDS);
                    log.info("✅ Топик {} создан", OUTPUT_TOPIC);
                    Thread.sleep(2000);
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
        String appId = "lc-bilindjer-" + System.currentTimeMillis();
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

        // Группируем по символу
        KGroupedStream<String, String> groupedBySymbol = dailyStream
                .selectKey((key, value) -> extractSymbol(value))
                .groupByKey(Grouped.with(Serdes.String(), Serdes.String()));

        // Агрегируем историю свечей в состояние (храним последние MAX_HISTORY дней)
        KTable<String, String> historyTable = groupedBySymbol
                .aggregate(
                        () -> "{\"prices\":[],\"dates\":[],\"highs\":[],\"lows\":[]}",
                        (symbol, dailyCandle, aggregate) -> addToHistory(aggregate, dailyCandle),
                        Materialized.with(Serdes.String(), Serdes.String())
                );

        // Преобразуем историю в уровни Боллинджера и ATR, отправляем в выходной топик
        historyTable.toStream()
                .flatMap((symbol, historyJson) -> {
                    List<KeyValue<String, String>> results = new ArrayList<>();
                    try {
                        BollingerData data = parseHistory(historyJson);

                        // Нужно минимум max(BB_PERIOD, ATR_PERIOD) дней для расчёта
                        int minRequired = Math.max(BB_PERIOD, ATR_PERIOD);

                        if (data.prices.size() >= minRequired) {
                            // Для каждого дня в истории (начиная с minRequired-го) рассчитываем уровни
                            for (int i = minRequired - 1; i < data.prices.size(); i++) {
                                // Берём последние BB_PERIOD цен для Боллинджера
                                List<BigDecimal> bbPrices = data.prices.subList(i - BB_PERIOD + 1, i + 1);

                                BigDecimal middle = calculateSMA(bbPrices);
                                BigDecimal stdDev = calculateStdDev(bbPrices, middle);
                                BigDecimal upper = middle.add(stdDev.multiply(BigDecimal.valueOf(BB_K)));
                                BigDecimal lower = middle.subtract(stdDev.multiply(BigDecimal.valueOf(BB_K)));

                                // Расчёт ATR за ATR_PERIOD дней
                                BigDecimal atr = calculateATR(data, i);

                                BigDecimal close = data.prices.get(i);
                                String date = data.dates.get(i);

                                if (date != null && middle != null) {
                                    ObjectNode level = objectMapper.createObjectNode();
                                    level.put("symbol", symbol);
                                    level.put("date", date);
                                    level.put("upper_band", upper);
                                    level.put("middle_band", middle);
                                    level.put("lower_band", lower);
                                    level.put("close", close);
                                    level.put("atr", atr);
                                    level.put("bb_period", BB_PERIOD);
                                    level.put("bb_k", BB_K);
                                    level.put("atr_period", ATR_PERIOD);

                                    String levelJson = objectMapper.writeValueAsString(level);
                                    results.add(KeyValue.pair(symbol, levelJson));
                                    levelsCalculated.incrementAndGet();

                                    if (levelsCalculated.get() % 1000 == 0) {
                                        log.info("📊 {} [{}]: upper={}, middle={}, lower={}, close={}, atr={}",
                                                symbol, date,
                                                upper.setScale(2, RoundingMode.HALF_UP),
                                                middle.setScale(2, RoundingMode.HALF_UP),
                                                lower.setScale(2, RoundingMode.HALF_UP),
                                                close.setScale(2, RoundingMode.HALF_UP),
                                                atr.setScale(4, RoundingMode.HALF_UP));
                                    } else {
                                        log.debug("📊 {} [{}]: upper={}, middle={}, lower={}, close={}, atr={}",
                                                symbol, date, upper, middle, lower, close, atr);
                                    }
                                }
                            }
                        }
                    } catch (Exception e) {
                        log.debug("Error processing history for {}: {}", symbol, e.getMessage());
                    }
                    return results;
                })
                .to(OUTPUT_TOPIC, Produced.with(Serdes.String(), Serdes.String()));

        // Статистика по входящим сообщениям
        dailyStream.foreach((key, value) -> {
            long processed = messagesProcessed.incrementAndGet();
            if (processed % 10000 == 0) {
                log.info("📥 Обработано дневных свечей: {}", String.format("%,d", processed));
            }
        });

        kafkaStreams = new KafkaStreams(builder.build(), props);

        kafkaStreams.setStateListener((newState, oldState) -> {
            if (newState == KafkaStreams.State.RUNNING) {
                log.info("✅ LCBilindjer is running");
            }
        });

        kafkaStreams.start();
        log.info("🚀 LCBilindjer started with ID: {}", appId);
    }

    private String extractSymbol(String dailyCandleJson) {
        try {
            JsonNode json = objectMapper.readTree(dailyCandleJson);
            return json.has("symbol") ? json.get("symbol").asText() : "UNKNOWN";
        } catch (Exception e) {
            return "UNKNOWN";
        }
    }

    /**
     * Добавляет новую дневную свечу в историю
     */
    private String addToHistory(String aggregate, String dailyCandle) {
        try {
            JsonNode candle = objectMapper.readTree(dailyCandle);
            String date = candle.has("date") ? candle.get("date").asText() : "";
            BigDecimal close = new BigDecimal(candle.get("close").asText());
            BigDecimal high = new BigDecimal(candle.get("high").asText());
            BigDecimal low = new BigDecimal(candle.get("low").asText());

            // Парсим существующую историю
            BollingerData data = parseHistory(aggregate);

            // Добавляем новую свечу
            data.dates.add(date);
            data.prices.add(close);
            data.highs.add(high);
            data.lows.add(low);

            // Оставляем достаточно истории для расчётов (BB_PERIOD + ATR_PERIOD + запас)
            int maxSize = Math.max(BB_PERIOD, ATR_PERIOD) * 3;
            while (data.dates.size() > maxSize) {
                data.dates.remove(0);
                data.prices.remove(0);
                data.highs.remove(0);
                data.lows.remove(0);
            }

            // Формируем новый JSON
            ObjectNode result = objectMapper.createObjectNode();
            result.put("prices", objectMapper.valueToTree(data.prices.stream().map(BigDecimal::toString).toArray()));
            result.put("dates", objectMapper.valueToTree(data.dates.toArray()));
            result.put("highs", objectMapper.valueToTree(data.highs.stream().map(BigDecimal::toString).toArray()));
            result.put("lows", objectMapper.valueToTree(data.lows.stream().map(BigDecimal::toString).toArray()));

            return objectMapper.writeValueAsString(result);

        } catch (Exception e) {
            log.debug("Error adding to history: {}", e.getMessage());
            return aggregate;
        }
    }

    /**
     * Парсит историю из JSON
     */
    private BollingerData parseHistory(String historyJson) throws Exception {
        JsonNode root = objectMapper.readTree(historyJson);
        BollingerData data = new BollingerData();

        if (root.has("prices") && root.get("prices").isArray()) {
            for (JsonNode p : root.get("prices")) {
                data.prices.add(new BigDecimal(p.asText()));
            }
        }
        if (root.has("dates") && root.get("dates").isArray()) {
            for (JsonNode d : root.get("dates")) {
                data.dates.add(d.asText());
            }
        }
        if (root.has("highs") && root.get("highs").isArray()) {
            for (JsonNode h : root.get("highs")) {
                data.highs.add(new BigDecimal(h.asText()));
            }
        }
        if (root.has("lows") && root.get("lows").isArray()) {
            for (JsonNode l : root.get("lows")) {
                data.lows.add(new BigDecimal(l.asText()));
            }
        }

        return data;
    }

    /**
     * Рассчитывает простое скользящее среднее
     */
    private BigDecimal calculateSMA(List<BigDecimal> prices) {
        if (prices == null || prices.isEmpty()) return BigDecimal.ZERO;

        BigDecimal sum = BigDecimal.ZERO;
        for (BigDecimal price : prices) {
            sum = sum.add(price);
        }
        return sum.divide(new BigDecimal(prices.size()), 4, RoundingMode.HALF_UP);
    }

    /**
     * Рассчитывает стандартное отклонение
     */
    private BigDecimal calculateStdDev(List<BigDecimal> prices, BigDecimal mean) {
        if (prices == null || prices.size() < 2) return BigDecimal.ZERO;

        BigDecimal sumSquaredDiff = BigDecimal.ZERO;
        for (BigDecimal price : prices) {
            BigDecimal diff = price.subtract(mean);
            sumSquaredDiff = sumSquaredDiff.add(diff.multiply(diff));
        }

        BigDecimal variance = sumSquaredDiff.divide(new BigDecimal(prices.size()), 8, RoundingMode.HALF_UP);
        return BigDecimal.valueOf(Math.sqrt(variance.doubleValue())).setScale(4, RoundingMode.HALF_UP);
    }

    /**
     * Рассчитывает Average True Range для заданного дня
     * @param data исторические данные
     * @param index индекс текущего дня (от 0)
     * @return ATR за ATR_PERIOD дней
     */
    private BigDecimal calculateATR(BollingerData data, int index) {
        if (index < ATR_PERIOD - 1) return BigDecimal.ZERO;

        List<BigDecimal> trueRanges = new ArrayList<>();

        // Первый день ATR-периода: TR = high - low
        int startIndex = index - ATR_PERIOD + 1;
        BigDecimal firstTR = data.highs.get(startIndex).subtract(data.lows.get(startIndex));
        trueRanges.add(firstTR);

        // Остальные дни: TR = max(high-low, |high-prevClose|, |low-prevClose|)
        for (int i = startIndex + 1; i <= index; i++) {
            BigDecimal high = data.highs.get(i);
            BigDecimal low = data.lows.get(i);
            BigDecimal prevClose = data.prices.get(i - 1);

            BigDecimal tr = calculateTrueRange(high, low, prevClose);
            trueRanges.add(tr);
        }

        // SMA от trueRanges
        BigDecimal sum = BigDecimal.ZERO;
        for (BigDecimal tr : trueRanges) {
            sum = sum.add(tr);
        }

        return sum.divide(new BigDecimal(ATR_PERIOD), 4, RoundingMode.HALF_UP);
    }

    /**
     * Рассчитывает True Range для одного дня
     */
    private BigDecimal calculateTrueRange(BigDecimal high, BigDecimal low, BigDecimal prevClose) {
        BigDecimal method1 = high.subtract(low);
        BigDecimal method2 = high.subtract(prevClose).abs();
        BigDecimal method3 = low.subtract(prevClose).abs();

        return method1.max(method2).max(method3);
    }

    @PreDestroy
    public void shutdown() {
        log.info("🛑 Shutting down LCBilindjer...");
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
        log.info("📊 LC: ПОЛОСЫ БОЛЛИНДЖЕРА + ATR - ОТЧЁТ");
        log.info(separator);
        log.info("   📥 Обработано дневных свечей: {}", String.format("%,d", messagesProcessed.get()));
        log.info("   📐 Рассчитано уровней:        {}", String.format("%,d", levelsCalculated.get()));
        log.info("   ⚙️ Параметры Боллинджера: PERIOD={}, K={}", BB_PERIOD, BB_K);
        log.info("   ⚙️ Параметры ATR: PERIOD={}", ATR_PERIOD);
        log.info("   📤 Выходной топик: {}", OUTPUT_TOPIC);
        if (startTime != null && endTime != null) {
            Duration duration = Duration.between(startTime, endTime);
            log.info("   ⏱️ Длительность: {} ms ({} сек)", duration.toMillis(), duration.getSeconds());
        }
        log.info(separator);
        log.info("⚠️  Если расчёт завершён, закомментируйте @Component в LCBilindjer");
    }

    // ==================== ВНУТРЕННИЕ КЛАССЫ ====================

    private static class BollingerData {
        List<BigDecimal> prices = new ArrayList<>();
        List<String> dates = new ArrayList<>();
        List<BigDecimal> highs = new ArrayList<>();
        List<BigDecimal> lows = new ArrayList<>();
    }
}