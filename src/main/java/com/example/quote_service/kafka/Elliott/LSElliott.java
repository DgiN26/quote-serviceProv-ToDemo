// Файл: LSElliott.java
// Путь: com.example.quote_service.kafka.Elliott.LSElliott

package com.example.quote_service.kafka.Elliott;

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
 * LSElliott - Level Calculator для теории волн Эллиотта
 *
 * ВЕРСИЯ 3.0: ИСПРАВЛЕННАЯ ЛОГИКА ПРИОРИТЕТА СИГНАЛОВ
 *
 * ИЗМЕНЕНИЯ:
 * 1. STRONG_BUY проверяется ПЕРЕД STRONG_SELL (правильный приоритет)
 * 2. Поиск КОНКРЕТНОЙ точки входа (волна C + недельный импульс)
 * 3. Фильтрация экстремумов по минимальной амплитуде
 * 4. Добавлена проверка качества волновой структуры
 * 5. Улучшенные логи для отладки
 */
//@Component
public class LSElliott {

    private static final Logger log = LoggerFactory.getLogger(LSElliott.class);

    // ================================================
    // ПАРАМЕТРЫ ВОЛН ЭЛЛИОТТА
    // ================================================
    private static final int MIN_WAVE_LOOKBACK = 5;
    private static final int MAX_WAVE_LOOKBACK = 200;

    // Минимальное отклонение для экстремума (1% вместо 0.01%)
    private static final double MIN_EXTREME_DEVIATION = 0.01;

    // Минимальная амплитуда волны относительно цены
    private static final double MIN_WAVE_AMPLITUDE = 0.02; // 2%

    // Коэффициенты Фибоначчи
    private static final double FIB_382 = 0.382;
    private static final double FIB_500 = 0.500;
    private static final double FIB_618 = 0.618;
    private static final double FIB_786 = 0.786;
    private static final double FIB_100 = 1.000;
    private static final double FIB_1272 = 1.272;
    private static final double FIB_1618 = 1.618;

    // Допуск для проверки Фибоначчи
    private static final double FIB_TOLERANCE = 0.15;

    // ================================================
    // KAFKA КОНФИГУРАЦИЯ
    // ================================================
    private static final String DAILY_TOPIC = "daily_candles";
    private static final String WEEKLY_TOPIC = "weekly_candles";
    private static final String OUTPUT_TOPIC = "LSElliott";

    @Value("${spring.kafka.bootstrap-servers:localhost:9092}")
    private String bootstrapServers;

    private final ObjectMapper objectMapper = new ObjectMapper()
            .registerModule(new JavaTimeModule())
            .disable(SerializationFeature.WRITE_DATES_AS_TIMESTAMPS);

    private KafkaStreams kafkaStreams;

    private final Map<String, DailyHistory> dailyHistoryStore = new ConcurrentHashMap<>();
    private final Map<String, WeeklyWaveStructure> weeklyWaveStore = new ConcurrentHashMap<>();

    private LocalDateTime startTime;
    private LocalDateTime endTime;
    private final AtomicLong levelsCalculated = new AtomicLong(0);
    private final AtomicLong dailyProcessed = new AtomicLong(0);

    // Счётчики для отладки
    private final AtomicLong strongBuyCount = new AtomicLong(0);
    private final AtomicLong strongSellCount = new AtomicLong(0);
    private final AtomicLong buyCount = new AtomicLong(0);
    private final AtomicLong sellCount = new AtomicLong(0);
    private final AtomicLong noSignalCount = new AtomicLong(0);

    @PostConstruct
    public void init() {
        startTime = LocalDateTime.now();
        log.info("📊 ========== LC: ВОЛНЫ ЭЛЛИОТТА v3.0 (ИСПРАВЛЕННАЯ ЛОГИКА) ==========");
        log.info("📅 Started at: {}", startTime.format(DateTimeFormatter.ofPattern("yyyy-MM-dd HH:mm:ss.SSS")));
        log.info("📋 Daily input topic: {}", DAILY_TOPIC);
        log.info("📋 Weekly input topic: {}", WEEKLY_TOPIC);
        log.info("📤 Output topic: {}", OUTPUT_TOPIC);
        log.info("");
        log.info("⚙️ Параметры v3.0:");
        log.info("   MIN_EXTREME_DEVIATION: {}%", MIN_EXTREME_DEVIATION * 100);
        log.info("   MIN_WAVE_AMPLITUDE: {}%", MIN_WAVE_AMPLITUDE * 100);
        log.info("   FIB_TOLERANCE: {}", FIB_TOLERANCE);
        log.info("");
        log.info("📈 ИСПРАВЛЕННАЯ ЛОГИКА:");
        log.info("   1. STRONG_BUY  = WAVE_C_COMPLETED + IMPULSE_12345 + FIB_OK");
        log.info("   2. STRONG_SELL = WAVE_5_DIVERGENCE (недельная)");
        log.info("   3. BUY         = WAVE_C_COMPLETED (дневная коррекция)");
        log.info("   4. NO_SIGNAL   = нет чёткой структуры");

        ensureTopicExists();
        startStreams();
    }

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
        String appId = "ls-elliott-v3-" + System.currentTimeMillis();
        props.put(StreamsConfig.APPLICATION_ID_CONFIG, appId);
        props.put(StreamsConfig.BOOTSTRAP_SERVERS_CONFIG, bootstrapServers);
        props.put(StreamsConfig.DEFAULT_KEY_SERDE_CLASS_CONFIG, Serdes.String().getClass());
        props.put(StreamsConfig.DEFAULT_VALUE_SERDE_CLASS_CONFIG, Serdes.String().getClass());
        props.put(StreamsConfig.COMMIT_INTERVAL_MS_CONFIG, 5000);
        props.put(StreamsConfig.NUM_STREAM_THREADS_CONFIG, 1);

        StreamsBuilder builder = new StreamsBuilder();

        // ================================================
        // 1. НЕДЕЛЬНЫЙ АНАЛИЗ (глобальная структура)
        // ================================================
        KStream<String, String> weeklyStream = builder.stream(WEEKLY_TOPIC,
                Consumed.with(Serdes.String(), Serdes.String()));

        KGroupedStream<String, String> groupedWeekly = weeklyStream
                .selectKey((key, value) -> extractSymbol(value))
                .groupByKey(Grouped.with(Serdes.String(), Serdes.String()));

        KTable<String, String> weeklyHistoryTable = groupedWeekly
                .aggregate(
                        () -> "{\"highs\":[],\"lows\":[],\"closes\":[],\"dates\":[]}",
                        (symbol, weeklyCandle, aggregate) -> addToWeeklyHistory(aggregate, weeklyCandle),
                        Materialized.with(Serdes.String(), Serdes.String())
                );

        weeklyHistoryTable.toStream()
                .foreach((symbol, historyJson) -> {
                    try {
                        WeeklyWaveStructure weeklyWaves = analyzeWeeklyWaves(symbol, historyJson);
                        if (weeklyWaves != null) {
                            weeklyWaveStore.put(symbol, weeklyWaves);
                        }
                    } catch (Exception e) {
                        log.debug("Error analyzing weekly waves for {}: {}", symbol, e.getMessage());
                    }
                });

        // ================================================
        // 2. ДНЕВНОЙ АНАЛИЗ (локальные волны + точки входа)
        // ================================================
        KStream<String, String> dailyStream = builder.stream(DAILY_TOPIC,
                Consumed.with(Serdes.String(), Serdes.String()));

        KGroupedStream<String, String> groupedDaily = dailyStream
                .selectKey((key, value) -> extractSymbol(value))
                .groupByKey(Grouped.with(Serdes.String(), Serdes.String()));

        KTable<String, String> dailyHistoryTable = groupedDaily
                .aggregate(
                        () -> "{\"highs\":[],\"lows\":[],\"closes\":[],\"dates\":[]}",
                        (symbol, dailyCandle, aggregate) -> addToDailyHistory(aggregate, dailyCandle),
                        Materialized.with(Serdes.String(), Serdes.String())
                );

        dailyHistoryTable.toStream()
                .flatMap((symbol, historyJson) -> {
                    List<KeyValue<String, String>> results = new ArrayList<>();
                    try {
                        DailyHistory data = parseDailyHistory(historyJson);

                        if (data.prices.size() >= MIN_WAVE_LOOKBACK * 5) {

                            // 1. Находим экстремумы на дневных данных
                            List<Extremum> dailyExtremums = findExtremums(data.prices, data.dates);

                            // 2. Фильтруем экстремумы по амплитуде
                            List<Extremum> filteredExtremums = filterByAmplitude(dailyExtremums);

                            // 3. Ищем дневные волны (A-B-C и 1-2-3-4-5)
                            DailyWavePattern dailyWaves = findDailyWaves(filteredExtremums, data);

                            // 4. Получаем недельную структуру для этого символа
                            WeeklyWaveStructure weeklyWaves = weeklyWaveStore.get(symbol);

                            // 5. Комбинируем таймфреймы (ИСПРАВЛЕННАЯ ЛОГИКА)
                            String combinedRecommendation = determineCombinedRecommendation(
                                    symbol, dailyWaves, weeklyWaves);

                            // Считаем статистику
                            switch (combinedRecommendation) {
                                case "STRONG_BUY": strongBuyCount.incrementAndGet(); break;
                                case "STRONG_SELL": strongSellCount.incrementAndGet(); break;
                                case "BUY": buyCount.incrementAndGet(); break;
                                case "SELL": sellCount.incrementAndGet(); break;
                                default: noSignalCount.incrementAndGet();
                            }

                            String date = data.dates.get(data.dates.size() - 1);
                            BigDecimal close = data.prices.get(data.prices.size() - 1);

                            ObjectNode level = objectMapper.createObjectNode();
                            level.put("symbol", symbol);
                            level.put("date", date);
                            level.put("close", close);

                            // Дневные волны
                            if (dailyWaves != null) {
                                level.put("daily_wave_type", dailyWaves.type);
                                level.put("daily_wave_phase", dailyWaves.phase);
                                if (dailyWaves.waveAPrice != null) level.put("daily_wave_a", dailyWaves.waveAPrice);
                                if (dailyWaves.waveBPrice != null) level.put("daily_wave_b", dailyWaves.waveBPrice);
                                if (dailyWaves.waveCPrice != null) level.put("daily_wave_c", dailyWaves.waveCPrice);
                                level.put("daily_fib_ratio", dailyWaves.fibRatio != null ? dailyWaves.fibRatio : BigDecimal.ZERO);
                            }

                            // Недельные волны (глобальный контекст)
                            if (weeklyWaves != null) {
                                level.put("weekly_wave_type", weeklyWaves.type);
                                level.put("weekly_wave_phase", weeklyWaves.phase);
                                if (weeklyWaves.wave3Price != null) level.put("weekly_wave_3", weeklyWaves.wave3Price);
                                if (weeklyWaves.wave4Price != null) level.put("weekly_wave_4", weeklyWaves.wave4Price);
                                if (weeklyWaves.wave5Price != null) level.put("weekly_wave_5", weeklyWaves.wave5Price);
                            }

                            level.put("combined_recommendation", combinedRecommendation);
                            level.put("min_wave_lookback", MIN_WAVE_LOOKBACK);
                            level.put("max_wave_lookback", MAX_WAVE_LOOKBACK);

                            String levelJson = objectMapper.writeValueAsString(level);
                            results.add(KeyValue.pair(symbol, levelJson));
                            levelsCalculated.incrementAndGet();

                            if (levelsCalculated.get() % 100 == 0) {
                                log.info("📊 {} [{}]: Daily={}, Weekly={}, Fib={}, Rec={} [BUY:{}, SELL:{}, NONE:{}]",
                                        symbol, date,
                                        dailyWaves != null ? dailyWaves.type : "NONE",
                                        weeklyWaves != null ? weeklyWaves.type + "/" + weeklyWaves.phase : "NONE",
                                        dailyWaves != null && dailyWaves.fibRatio != null ?
                                                dailyWaves.fibRatio.setScale(2, RoundingMode.HALF_UP) : "N/A",
                                        combinedRecommendation,
                                        strongBuyCount.get(), strongSellCount.get(), noSignalCount.get());
                            }
                        }
                    } catch (Exception e) {
                        log.debug("Error processing daily waves for {}: {}", symbol, e.getMessage());
                    }
                    return results;
                })
                .to(OUTPUT_TOPIC, Produced.with(Serdes.String(), Serdes.String()));

        dailyStream.foreach((key, value) -> {
            long processed = dailyProcessed.incrementAndGet();
            if (processed % 10000 == 0) {
                log.info("📥 Обработано дневных свечей: {}", String.format("%,d", processed));
            }
        });

        kafkaStreams = new KafkaStreams(builder.build(), props);
        kafkaStreams.start();
        log.info("🚀 LSElliott v3.0 started with ID: {}", appId);
    }

    private String extractSymbol(String candleJson) {
        try {
            JsonNode json = objectMapper.readTree(candleJson);
            return json.has("symbol") ? json.get("symbol").asText() : "UNKNOWN";
        } catch (Exception e) {
            return "UNKNOWN";
        }
    }

    // ==================== НЕДЕЛЬНЫЕ МЕТОДЫ ====================

    private String addToWeeklyHistory(String aggregate, String weeklyCandle) {
        try {
            JsonNode candle = objectMapper.readTree(weeklyCandle);
            String date = candle.has("week_end_date") ? candle.get("week_end_date").asText() : "";
            BigDecimal high = new BigDecimal(candle.get("high").asText());
            BigDecimal low = new BigDecimal(candle.get("low").asText());
            BigDecimal close = new BigDecimal(candle.get("close").asText());

            JsonNode root = objectMapper.readTree(aggregate);
            List<BigDecimal> highs = new ArrayList<>();
            List<BigDecimal> lows = new ArrayList<>();
            List<BigDecimal> closes = new ArrayList<>();
            List<String> dates = new ArrayList<>();

            if (root.has("highs")) {
                for (JsonNode h : root.get("highs")) highs.add(new BigDecimal(h.asText()));
            }
            if (root.has("lows")) {
                for (JsonNode l : root.get("lows")) lows.add(new BigDecimal(l.asText()));
            }
            if (root.has("closes")) {
                for (JsonNode c : root.get("closes")) closes.add(new BigDecimal(c.asText()));
            }
            if (root.has("dates")) {
                for (JsonNode d : root.get("dates")) dates.add(d.asText());
            }

            highs.add(high);
            lows.add(low);
            closes.add(close);
            dates.add(date);

            if (dates.size() > MAX_WAVE_LOOKBACK) {
                dates.remove(0);
                highs.remove(0);
                lows.remove(0);
                closes.remove(0);
            }

            ObjectNode result = objectMapper.createObjectNode();
            result.put("highs", objectMapper.valueToTree(highs.stream().map(BigDecimal::toString).toArray()));
            result.put("lows", objectMapper.valueToTree(lows.stream().map(BigDecimal::toString).toArray()));
            result.put("closes", objectMapper.valueToTree(closes.stream().map(BigDecimal::toString).toArray()));
            result.put("dates", objectMapper.valueToTree(dates.toArray()));

            return objectMapper.writeValueAsString(result);
        } catch (Exception e) {
            return aggregate;
        }
    }

    private WeeklyWaveStructure analyzeWeeklyWaves(String symbol, String historyJson) throws Exception {
        JsonNode root = objectMapper.readTree(historyJson);

        List<BigDecimal> highs = new ArrayList<>();
        List<BigDecimal> lows = new ArrayList<>();
        List<BigDecimal> closes = new ArrayList<>();

        for (JsonNode h : root.get("highs")) highs.add(new BigDecimal(h.asText()));
        for (JsonNode l : root.get("lows")) lows.add(new BigDecimal(l.asText()));
        for (JsonNode c : root.get("closes")) closes.add(new BigDecimal(c.asText()));

        if (highs.size() < MIN_WAVE_LOOKBACK * 3) return null;

        // Находим экстремумы на недельных данных
        List<Extremum> weeklyExtremums = findExtremums(closes, extractDates(root));

        if (weeklyExtremums.size() < 5) return null;

        // Ищем импульсную структуру (1-2-3-4-5)
        WeeklyWaveStructure result = new WeeklyWaveStructure();
        result.type = "UNKNOWN";
        result.phase = "UNKNOWN";

        // Ищем с конца (последнюю завершённую структуру)
        for (int i = weeklyExtremums.size() - 5; i >= 0; i--) {
            Extremum e1 = weeklyExtremums.get(i);
            Extremum e2 = weeklyExtremums.get(i + 1);
            Extremum e3 = weeklyExtremums.get(i + 2);
            Extremum e4 = weeklyExtremums.get(i + 3);
            Extremum e5 = weeklyExtremums.get(i + 4);

            // Паттерн: LOW-HIGH-LOW-HIGH-LOW (бычий импульс 1-2-3-4-5)
            boolean isRising = !e1.isPeak && e2.isPeak && !e3.isPeak && e4.isPeak && !e5.isPeak;

            if (isRising) {
                // Проверяем правило: волна 4 не перекрывает волну 1
                // (e4 > e2 для бычьего тренда)
                if (e4.price.compareTo(e2.price) > 0) {
                    result.type = "IMPULSE_12345";
                    result.wave3Price = e3.price;
                    result.wave4Price = e4.price;
                    result.wave5Price = e5.price;

                    // Проверяем дивергенцию на волне 5
                    if (e5.price.compareTo(e3.price) > 0 && e5.price.compareTo(e4.price) < 0) {
                        result.phase = "WAVE_5_DIVERGENCE";
                    } else {
                        result.phase = "IMPULSE_COMPLETED";
                    }
                    break;
                }
            }
        }

        return result;
    }

    private List<String> extractDates(JsonNode root) {
        List<String> dates = new ArrayList<>();
        if (root.has("dates")) {
            for (JsonNode d : root.get("dates")) {
                dates.add(d.asText());
            }
        }
        return dates;
    }

    // ==================== ДНЕВНЫЕ МЕТОДЫ ====================

    private String addToDailyHistory(String aggregate, String dailyCandle) {
        try {
            JsonNode candle = objectMapper.readTree(dailyCandle);
            String date = candle.has("date") ? candle.get("date").asText() : "";
            BigDecimal high = new BigDecimal(candle.get("high").asText());
            BigDecimal low = new BigDecimal(candle.get("low").asText());
            BigDecimal close = new BigDecimal(candle.get("close").asText());

            DailyHistory data = parseDailyHistory(aggregate);
            data.dates.add(date);
            data.highs.add(high);
            data.lows.add(low);
            data.prices.add(close);

            while (data.dates.size() > MAX_WAVE_LOOKBACK) {
                data.dates.remove(0);
                data.highs.remove(0);
                data.lows.remove(0);
                data.prices.remove(0);
            }

            ObjectNode result = objectMapper.createObjectNode();
            result.put("prices", objectMapper.valueToTree(data.prices.stream().map(BigDecimal::toString).toArray()));
            result.put("dates", objectMapper.valueToTree(data.dates.toArray()));
            result.put("highs", objectMapper.valueToTree(data.highs.stream().map(BigDecimal::toString).toArray()));
            result.put("lows", objectMapper.valueToTree(data.lows.stream().map(BigDecimal::toString).toArray()));

            return objectMapper.writeValueAsString(result);

        } catch (Exception e) {
            return aggregate;
        }
    }

    private DailyHistory parseDailyHistory(String historyJson) throws Exception {
        JsonNode root = objectMapper.readTree(historyJson);
        DailyHistory data = new DailyHistory();

        if (root.has("prices") && root.get("prices").isArray()) {
            for (JsonNode p : root.get("prices")) data.prices.add(new BigDecimal(p.asText()));
        }
        if (root.has("dates") && root.get("dates").isArray()) {
            for (JsonNode d : root.get("dates")) data.dates.add(d.asText());
        }
        if (root.has("highs") && root.get("highs").isArray()) {
            for (JsonNode h : root.get("highs")) data.highs.add(new BigDecimal(h.asText()));
        }
        if (root.has("lows") && root.get("lows").isArray()) {
            for (JsonNode l : root.get("lows")) data.lows.add(new BigDecimal(l.asText()));
        }

        return data;
    }

    private List<Extremum> findExtremums(List<BigDecimal> prices, List<String> dates) {
        List<Extremum> extremums = new ArrayList<>();

        for (int i = 1; i < prices.size() - 1; i++) {
            BigDecimal prev = prices.get(i - 1);
            BigDecimal curr = prices.get(i);
            BigDecimal next = prices.get(i + 1);

            // Пик (локальный максимум)
            if (curr.compareTo(prev) > 0 && curr.compareTo(next) > 0) {
                double deviation = Math.abs(curr.subtract(prev).doubleValue() / curr.doubleValue());
                if (deviation >= MIN_EXTREME_DEVIATION) {
                    extremums.add(new Extremum(i, true, curr, dates.get(i)));
                }
            }
            // Спад (локальный минимум)
            else if (curr.compareTo(prev) < 0 && curr.compareTo(next) < 0) {
                double deviation = Math.abs(curr.subtract(prev).doubleValue() / curr.doubleValue());
                if (deviation >= MIN_EXTREME_DEVIATION) {
                    extremums.add(new Extremum(i, false, curr, dates.get(i)));
                }
            }
        }

        return extremums;
    }

    /**
     * Фильтрует экстремумы, оставляя только значимые по амплитуде
     */
    private List<Extremum> filterByAmplitude(List<Extremum> extremums) {
        if (extremums.size() < 3) return extremums;

        List<Extremum> filtered = new ArrayList<>();
        filtered.add(extremums.get(0));

        for (int i = 1; i < extremums.size(); i++) {
            Extremum current = extremums.get(i);
            Extremum prev = filtered.get(filtered.size() - 1);

            // Вычисляем амплитуду движения
            BigDecimal amplitude = current.price.subtract(prev.price).abs()
                    .divide(prev.price, 4, RoundingMode.HALF_UP);

            // Если амплитуда достаточна или меняется направление — добавляем
            if (amplitude.doubleValue() >= MIN_WAVE_AMPLITUDE ||
                    current.isPeak != prev.isPeak) {
                filtered.add(current);
            } else {
                // Заменяем предыдущий, если текущий экстремальнее
                if ((prev.isPeak && current.price.compareTo(prev.price) > 0) ||
                        (!prev.isPeak && current.price.compareTo(prev.price) < 0)) {
                    filtered.set(filtered.size() - 1, current);
                }
            }
        }

        return filtered;
    }

    private DailyWavePattern findDailyWaves(List<Extremum> extremums, DailyHistory data) {
        DailyWavePattern result = new DailyWavePattern();
        result.type = "UNKNOWN";
        result.phase = "CONSOLIDATION";
        result.fibRatio = BigDecimal.ZERO;

        if (extremums.size() < 3) return result;

        // Ищем ПОСЛЕДНЮЮ коррекционную структуру A-B-C (с конца)
        for (int i = extremums.size() - 3; i >= 0; i--) {
            Extremum e1 = extremums.get(i);
            Extremum e2 = extremums.get(i + 1);
            Extremum e3 = extremums.get(i + 2);

            // Проверяем, что это разные экстремумы
            if (e1.isPeak == e2.isPeak || e2.isPeak == e3.isPeak || e1.isPeak != e3.isPeak) {
                continue;
            }

            // A-B-C медвежий (PEAK-LOW-PEAK)
            if (e1.isPeak && !e2.isPeak && e3.isPeak) {
                BigDecimal waveA = e1.price.subtract(e2.price).abs();
                BigDecimal waveC = e3.price.subtract(e2.price).abs();

                if (waveA.compareTo(BigDecimal.ZERO) != 0) {
                    result.fibRatio = waveC.divide(waveA, 4, RoundingMode.HALF_UP);
                }

                result.type = "CORRECTIVE_ABC_BEARISH";
                result.phase = "WAVE_C_COMPLETED";
                result.waveAPrice = e1.price;
                result.waveBPrice = e2.price;
                result.waveCPrice = e3.price;
                break;
            }
            // A-B-C бычий (LOW-PEAK-LOW)
            else if (!e1.isPeak && e2.isPeak && !e3.isPeak) {
                BigDecimal waveA = e2.price.subtract(e1.price).abs();
                BigDecimal waveC = e2.price.subtract(e3.price).abs();

                if (waveA.compareTo(BigDecimal.ZERO) != 0) {
                    result.fibRatio = waveC.divide(waveA, 4, RoundingMode.HALF_UP);
                }

                result.type = "CORRECTIVE_ABC_BULLISH";
                result.phase = "WAVE_C_COMPLETED";
                result.waveAPrice = e1.price;
                result.waveBPrice = e2.price;
                result.waveCPrice = e3.price;
                break;
            }
        }

        return result;
    }

    /**
     * Проверяет, соответствует ли соотношение волн C/A уровням Фибоначчи
     */
    private boolean isFibOk(BigDecimal fibRatio) {
        if (fibRatio == null || fibRatio.compareTo(BigDecimal.ZERO) == 0) return false;

        double fib = fibRatio.doubleValue();

        // Проверяем основные уровни Фибоначчи
        double[] fibLevels = {FIB_382, FIB_500, FIB_618, FIB_786, FIB_100, FIB_1272, FIB_1618};

        for (double level : fibLevels) {
            if (Math.abs(fib - level) < FIB_TOLERANCE) {
                return true;
            }
        }

        return false;
    }

    /**
     * ИСПРАВЛЕННАЯ ЛОГИКА: STRONG_BUY имеет ПРИОРИТЕТ над STRONG_SELL!
     */
    private String determineCombinedRecommendation(
            String symbol, DailyWavePattern dailyWaves, WeeklyWaveStructure weeklyWaves) {

        boolean hasDaily = dailyWaves != null && !"UNKNOWN".equals(dailyWaves.type);
        boolean hasWeekly = weeklyWaves != null && !"UNKNOWN".equals(weeklyWaves.type);
        boolean dailyCCompleted = hasDaily && "WAVE_C_COMPLETED".equals(dailyWaves.phase);
        boolean weeklyImpulse = hasWeekly && "IMPULSE_12345".equals(weeklyWaves.type);
        boolean weeklyDivergence = hasWeekly && "WAVE_5_DIVERGENCE".equals(weeklyWaves.phase);
        boolean fibOk = hasDaily && isFibOk(dailyWaves.fibRatio);

        // ================================================
        // ПРИОРИТЕТ 1: STRONG_BUY
        // Волна C завершена + недельный импульс + коррекция Фибоначчи
        // ================================================
        if (dailyCCompleted && weeklyImpulse && fibOk) {
            log.debug("{} => STRONG_BUY: daily={}, weekly={}, fib={}",
                    symbol, dailyWaves.type, weeklyWaves.type,
                    dailyWaves.fibRatio.setScale(2, RoundingMode.HALF_UP));
            return "STRONG_BUY";
        }

        // ================================================
        // ПРИОРИТЕТ 2: BUY (слабее, но тоже сигнал)
        // Волна C завершена + недельный импульс (без Фибо)
        // ================================================
        if (dailyCCompleted && weeklyImpulse) {
            log.debug("{} => BUY (no fib): daily={}, weekly={}",
                    symbol, dailyWaves.type, weeklyWaves.type);
            return "BUY";
        }

        // ================================================
        // ПРИОРИТЕТ 3: STRONG_SELL
        // Недельная дивергенция на волне 5
        // ================================================
        if (weeklyDivergence) {
            log.debug("{} => STRONG_SELL: weekly_phase={}", symbol, weeklyWaves.phase);
            return "STRONG_SELL";
        }

        // ================================================
        // ПРИОРИТЕТ 4: BUY (только дневная коррекция)
        // ================================================
        if (dailyCCompleted) {
            log.debug("{} => BUY (daily only): daily={}", symbol, dailyWaves.type);
            return "BUY";
        }

        // ================================================
        // ПРИОРИТЕТ 5: NO_SIGNAL
        // ================================================
        return "NO_SIGNAL";
    }

    @PreDestroy
    public void shutdown() {
        log.info("🛑 Shutting down LSElliott v3.0...");
        endTime = LocalDateTime.now();

        if (kafkaStreams != null) {
            kafkaStreams.close(Duration.ofSeconds(30));
        }

        String separator = "=".repeat(80);
        log.info(separator);
        log.info("📊 LC: ВОЛНЫ ЭЛЛИОТТА v3.0 - ОТЧЁТ");
        log.info(separator);
        log.info("   📥 Обработано дневных свечей: {}", String.format("%,d", dailyProcessed.get()));
        log.info("   📐 Рассчитано уровней:          {}", String.format("%,d", levelsCalculated.get()));
        log.info("");
        log.info("   📊 СИГНАЛЫ:");
        log.info("   STRONG_BUY:  {}", strongBuyCount.get());
        log.info("   STRONG_SELL: {}", strongSellCount.get());
        log.info("   BUY:         {}", buyCount.get());
        log.info("   NO_SIGNAL:   {}", noSignalCount.get());
        log.info("");
        log.info("   📤 Выходной топик:              {}", OUTPUT_TOPIC);
        if (startTime != null && endTime != null) {
            Duration duration = Duration.between(startTime, endTime);
            log.info("   ⏱️ Длительность: {} ms ({} сек)", duration.toMillis(), duration.getSeconds());
        }
        log.info(separator);
        log.info("⚠️  Если расчёт завершён, закомментируйте @Component в LSElliott");
        log.info("📈 v3.0: STRONG_BUY теперь имеет приоритет над STRONG_SELL!");
    }

    // ==================== ВНУТРЕННИЕ КЛАССЫ ====================

    private static class DailyHistory {
        List<BigDecimal> prices = new ArrayList<>();
        List<String> dates = new ArrayList<>();
        List<BigDecimal> highs = new ArrayList<>();
        List<BigDecimal> lows = new ArrayList<>();
    }

    private static class Extremum {
        int index;
        boolean isPeak;
        BigDecimal price;
        String date;

        Extremum(int index, boolean isPeak, BigDecimal price, String date) {
            this.index = index;
            this.isPeak = isPeak;
            this.price = price;
            this.date = date;
        }
    }

    private static class DailyWavePattern {
        String type;
        String phase;
        BigDecimal waveAPrice;
        BigDecimal waveBPrice;
        BigDecimal waveCPrice;
        BigDecimal fibRatio;
    }

    private static class WeeklyWaveStructure {
        String type;
        String phase;
        BigDecimal wave3Price;
        BigDecimal wave4Price;
        BigDecimal wave5Price;
        BigDecimal fibRatio;
    }
}