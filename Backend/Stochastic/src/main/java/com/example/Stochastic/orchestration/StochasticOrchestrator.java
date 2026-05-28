package com.example.Stochastic.orchestration;

import com.example.Stochastic.logging.Logger;
import com.example.Stochastic.orchestration.ZapuskMessage;
import com.example.Stochastic.sborka.StockSortMinutesJob;
import com.example.Stochastic.sborka.StocksDailyCandleAggregator;
import com.example.Stochastic.sborka.StockWeeklyCandleAggregator;
import com.example.Stochastic.logick.Trend;
import com.example.Stochastic.logick.Oscelytor;
import com.example.Stochastic.logick.LCStochasticStock;
import com.example.Stochastic.logick.MEStochasticv3;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.datatype.jsr310.JavaTimeModule;
import org.apache.kafka.clients.consumer.ConsumerConfig;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.clients.consumer.ConsumerRecords;
import org.apache.kafka.clients.consumer.KafkaConsumer;
import org.apache.kafka.common.serialization.StringDeserializer;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.boot.context.event.ApplicationReadyEvent;
import org.springframework.context.event.EventListener;
import org.springframework.stereotype.Component;

import jakarta.annotation.PreDestroy;
import java.time.Duration;
import java.time.LocalDateTime;
import java.util.Collections;
import java.util.Map;
import java.util.Properties;

@Component
public class StochasticOrchestrator {

    private final Logger log = Logger.getLogger(StochasticOrchestrator.class);
    private final ObjectMapper objectMapper = new ObjectMapper()
            .registerModule(new JavaTimeModule());

    @Value("${spring.kafka.bootstrap-servers:localhost:9092}")
    private String bootstrapServers;

    private static final String ZAPUSK_TOPIC = "ZapuskStrategiy";
    private static final String STRATEGY_NAME = "Stohastik";
    private static final String OFFSET_FILE = "logs/stochastic_processed_offsets.txt";

    private final OffsetTracker offsetTracker = new OffsetTracker(OFFSET_FILE);
    private volatile boolean running = true;

    @EventListener(ApplicationReadyEvent.class)
    public void start() {
        log.header("STOCHASTIC МИКРОСЕРВИС - ОРКЕСТРАТОР");
        log.info("📋 Мониторинг топика: {}", ZAPUSK_TOPIC);
        log.info("🎯 Имя стратегии: {}", STRATEGY_NAME);
        log.info("⏳ Ожидание заданий...");
        log.info("");

        Thread watcherThread = new Thread(this::watchZapuskTopic, "zapusk-watcher");
        watcherThread.setDaemon(true);
        watcherThread.start();
    }

    private void watchZapuskTopic() {
        Properties props = new Properties();
        props.put(ConsumerConfig.BOOTSTRAP_SERVERS_CONFIG, bootstrapServers);
        props.put(ConsumerConfig.GROUP_ID_CONFIG, "stochastic-orchestrator-" + System.currentTimeMillis());
        props.put(ConsumerConfig.KEY_DESERIALIZER_CLASS_CONFIG, StringDeserializer.class.getName());
        props.put(ConsumerConfig.VALUE_DESERIALIZER_CLASS_CONFIG, StringDeserializer.class.getName());
        props.put(ConsumerConfig.AUTO_OFFSET_RESET_CONFIG, "earliest");
        props.put(ConsumerConfig.ENABLE_AUTO_COMMIT_CONFIG, "false");

        try (KafkaConsumer<String, String> consumer = new KafkaConsumer<>(props)) {
            consumer.subscribe(Collections.singletonList(ZAPUSK_TOPIC));

            while (running) {
                ConsumerRecords<String, String> records = consumer.poll(Duration.ofSeconds(2));

                for (ConsumerRecord<String, String> record : records) {
                    long offset = record.offset();

                    if (offsetTracker.isProcessed(offset)) {
                        continue;
                    }

                    try {
                        ZapuskMessage message = objectMapper.readValue(record.value(), ZapuskMessage.class);

                        if (!STRATEGY_NAME.equals(message.getStrategy())) {
                            continue;
                        }

                        log.info("");
                        log.separator();
                        log.info("🔄 НАЙДЕНО ЗАДАНИЕ ДЛЯ STOCHASTIC");
                        log.info("   👤 User ID:     {}", message.getUserId());
                        log.info("   📅 Timestamp:   {}", message.getTimestamp());
                        log.info("   📋 Instruments: {}", message.getParameters() != null ?
                                message.getParameters().get("instruments") : "N/A");
                        log.separator();
                        log.info("");

                        processRequest(message);

                        offsetTracker.markProcessed(offset);

                        log.info("");
                        log.info("⏳ Ожидание следующего задания...");

                    } catch (Exception e) {
                        log.error("❌ Ошибка при обработке сообщения: {}", e.getMessage(), e);
                    }
                }
            }

        } catch (Exception e) {
            log.error("❌ Ошибка при чтении ZapuskStrategiy: {}", e.getMessage(), e);
        }
    }

    @SuppressWarnings("unchecked")
    private void processRequest(ZapuskMessage message) {
        LocalDateTime startTime = LocalDateTime.now();
        String userId = message.getUserId();
        Map<String, Object> params = message.getParameters();

        // Извлекаем параметры из JSON
        Map<String, Object> classicParams = params != null ?
                (Map<String, Object>) params.getOrDefault("classic", Collections.emptyMap()) : Collections.emptyMap();
        Map<String, Object> proParams = params != null ?
                (Map<String, Object>) params.getOrDefault("pro", Collections.emptyMap()) : Collections.emptyMap();
        boolean proEnabled = params != null &&
                getBooleanParam((Map<String, Object>) params.getOrDefault("pro", Collections.emptyMap()), "enabled", false);
        Map<String, Object> trendFilter = params != null ?
                (Map<String, Object>) params.getOrDefault("trend_filter", Collections.emptyMap()) : Collections.emptyMap();
        Map<String, Object> signals = params != null ?
                (Map<String, Object>) params.getOrDefault("signals", Collections.emptyMap()) : Collections.emptyMap();
        Map<String, Object> moneyManagement = params != null ?
                (Map<String, Object>) params.getOrDefault("money_management", Collections.emptyMap()) : Collections.emptyMap();
        Map<String, Object> signalPriority = params != null ?
                (Map<String, Object>) params.getOrDefault("signal_priority", Collections.emptyMap()) : Collections.emptyMap();
        Map<String, Object> entryConfig = params != null ?
                (Map<String, Object>) params.getOrDefault("entry", Collections.emptyMap()) : Collections.emptyMap();

        try {
            // Шаг 1: Сортировка минут
            log.info("📊 Шаг 1/8: Сортировка минут...");
            StockSortMinutesJob sortJob = new StockSortMinutesJob();
            sortJob.setBootstrapServers(bootstrapServers);
            sortJob.setInputTopic(userId);
            sortJob.setOutputTopic(userId + "_sm");
            sortJob.sortFromKafka();
            log.success("Сортировка завершена");

            // Шаг 2: Агрегация дневных свечей
            log.info("📊 Шаг 2/8: Агрегация дневных свечей...");
            StocksDailyCandleAggregator dailyAgg = new StocksDailyCandleAggregator();
            dailyAgg.setBootstrapServers(bootstrapServers);
            dailyAgg.setInputTopic(userId + "_sm");
            dailyAgg.setOutputTopic(userId + "_daily_candles");
            dailyAgg.aggregate();
            log.success("Дневные свечи созданы");

            // Шаг 3: Агрегация недельных свечей
            log.info("📊 Шаг 3/8: Агрегация недельных свечей...");
            StockWeeklyCandleAggregator weeklyAgg = new StockWeeklyCandleAggregator();
            weeklyAgg.setBootstrapServers(bootstrapServers);
            weeklyAgg.setInputTopic(userId + "_daily_candles");
            weeklyAgg.setOutputTopic(userId + "_weekly_candles");
            weeklyAgg.aggregate();
            log.success("Недельные свечи созданы");

            // Шаг 4: Расчёт трендов
            log.info("📊 Шаг 4/8: Расчёт трендов...");
            Trend trend = new Trend();
            trend.setBootstrapServers(bootstrapServers);
            trend.setInputTopic(userId + "_weekly_candles");
            trend.setOutputTopic(userId + "_trend");
            trend.setClassicParams(classicParams);
            trend.setProParams(proParams);
            trend.setProEnabled(proEnabled);
            trend.calculate();
            log.success("Тренды рассчитаны");

            // Шаг 5: Расчёт осциллятора
            log.info("📊 Шаг 5/8: Расчёт осциллятора...");
            Oscelytor oscelytor = new Oscelytor();
            oscelytor.setBootstrapServers(bootstrapServers);
            oscelytor.setInputTopic(userId + "_daily_candles");
            oscelytor.setOutputTopic(userId + "_oscelytor");
            oscelytor.setClassicParams(classicParams);
            oscelytor.setProParams(proParams);
            oscelytor.setProEnabled(proEnabled);
            oscelytor.calculate();
            log.success("Осциллятор рассчитан");

            // Шаг 6: Поиск дивергенций
            log.info("📊 Шаг 6/8: Поиск дивергенций...");
            LCStochasticStock lcStochastic = new LCStochasticStock();
            lcStochastic.setBootstrapServers(bootstrapServers);
            lcStochastic.setInputTopic(userId + "_daily_candles");
            lcStochastic.setOutputTopic(userId + "_divergence");
            lcStochastic.setClassicParams(classicParams);
            lcStochastic.setProParams(proParams);
            lcStochastic.setProEnabled(proEnabled);
            lcStochastic.calculate();
            log.success("Дивергенции найдены");

            // Шаг 7: Симуляция торговли
            log.info("📊 Шаг 7/8: Симуляция торговли...");
            MEStochasticv3 meStochastic = new MEStochasticv3();
            meStochastic.setBootstrapServers(bootstrapServers);
            meStochastic.setQuotesTopic(userId + "_sm");
            meStochastic.setTrendTopic(userId + "_trend");
            meStochastic.setOscelytorTopic(userId + "_oscelytor");
            meStochastic.setDivergenceTopic(userId + "_divergence");
            meStochastic.setResultsTopic(userId + "_results");
            meStochastic.setUserId(userId);
            meStochastic.setSignalPriority(signalPriority);
            meStochastic.setTrendFilter(trendFilter);
            meStochastic.setEntryConfig(entryConfig);
            meStochastic.setMoneyManagement(moneyManagement);
            meStochastic.simulate();
            log.success("Симуляция завершена");

            // Шаг 8: Очистка промежуточных топиков
            log.info("📊 Шаг 8/8: Очистка промежуточных топиков...");
            cleanupIntermediateTopics(userId);

            log.finish("ОБРАБОТКА ЗАВЕРШЕНА", startTime);
            log.info("   👤 User ID:   {}", userId);
            log.info("   📤 Результаты: {}", userId + "_results");
            log.info("   📁 Отчёты:    logs/{}/", userId);

        } catch (Exception e) {
            log.error("❌ Ошибка в конвейере: {}", e.getMessage(), e);
        }
    }

    private void cleanupIntermediateTopics(String userId) {
        try {
            String[] topicsToDelete = {
                    userId + "_sm",
                    userId + "_daily_candles",
                    userId + "_weekly_candles",
                    userId + "_trend",
                    userId + "_oscelytor",
                    userId + "_divergence"
            };

            TopicCleaner cleaner = new TopicCleaner(bootstrapServers);
            for (String topic : topicsToDelete) {
                cleaner.deleteTopic(topic);
            }
            log.success("Промежуточные топики удалены");
        } catch (Exception e) {
            log.warning("Ошибка при очистке топиков: {}", e.getMessage());
        }
    }

    private boolean getBooleanParam(Map<String, Object> params, String key, boolean defaultValue) {
        if (params == null || !params.containsKey(key)) return defaultValue;
        Object value = params.get(key);
        if (value instanceof Boolean) return (Boolean) value;
        return Boolean.parseBoolean(value.toString());
    }

    @PreDestroy
    public void shutdown() {
        log.info("🛑 Завершение StochasticOrchestrator...");
        running = false;
        offsetTracker.save();
        log.info("✅ Offset'ы сохранены");
    }
}