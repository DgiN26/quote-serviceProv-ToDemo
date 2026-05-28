// Файл: SortMinutesJob.java
// Путь: com.example.quote_service.kafka.SkalzyhaySrednyy.SortMinutesJob

package com.example.quote_service.kafka.SkalzyhaySrednyy;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.databind.SerializationFeature;
import com.fasterxml.jackson.datatype.jsr310.JavaTimeModule;
import org.apache.kafka.clients.admin.AdminClient;
import org.apache.kafka.clients.admin.AdminClientConfig;
import org.apache.kafka.clients.admin.NewTopic;
import org.apache.kafka.clients.consumer.ConsumerConfig;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.clients.consumer.ConsumerRecords;
import org.apache.kafka.clients.consumer.KafkaConsumer;
import org.apache.kafka.clients.producer.KafkaProducer;
import org.apache.kafka.clients.producer.ProducerConfig;
import org.apache.kafka.clients.producer.ProducerRecord;
import org.apache.kafka.common.serialization.StringDeserializer;
import org.apache.kafka.common.serialization.StringSerializer;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.boot.context.event.ApplicationReadyEvent;
import org.springframework.context.event.EventListener;
import org.springframework.stereotype.Component;

import java.time.Duration;
import java.time.LocalDateTime;
import java.time.format.DateTimeFormatter;
import java.util.*;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicLong;

/**
 * SortMinutesJob - ОДНОКРАТНЫЙ ЗАПУСК для создания отсортированного топика
 *
 * ЧТО ДЕЛАЕТ:
 * 1. Читает ВСЕ минуты из топика "quotes"
 * 2. Сортирует их по времени (begin)
 * 3. Сохраняет в новый топик "quotes_sorted"
 *
 * ЗАПУСКАЕТСЯ ОДИН РАЗ:
 * - После этого топик "quotes_sorted" можно использовать многократно
 * - Сам класс можно закомментировать или удалить после выполнения
 */
//@Component  // РАСКОММЕНТИРУЙ ДЛЯ ОДНОКРАТНОГО ЗАПУСКА, ПОТОМ ЗАКОММЕНТИРУЙ ОБРАТНО!
public class SortMinutesJob {

    private static final Logger log = LoggerFactory.getLogger(SortMinutesJob.class);

    private static final String SOURCE_TOPIC = "quotes";
    private static final String TARGET_TOPIC = "quotes_sorted";

    private static final int TARGET_PARTITIONS = 1;  // 1 партиция для гарантии порядка
    private static final short REPLICATION_FACTOR = 1;

    @Value("${spring.kafka.bootstrap-servers:localhost:9092}")
    private String bootstrapServers;

    private final ObjectMapper objectMapper = new ObjectMapper()
            .registerModule(new JavaTimeModule())
            .disable(SerializationFeature.WRITE_DATES_AS_TIMESTAMPS);

    @EventListener(ApplicationReadyEvent.class)
    public void sortAndSaveToKafka() {
        log.info("🔄 ========== SORT MINUTES JOB STARTED ==========");
        log.info("📋 Source topic: {}", SOURCE_TOPIC);
        log.info("📋 Target topic: {}", TARGET_TOPIC);
        log.info("⚠️  ЭТОТ ЗАПУСК - ОДНОКРАТНЫЙ! После завершения закомментируйте @Component");

        long startTime = System.currentTimeMillis();

        try {
            // Шаг 1: Создаём целевой топик
            ensureTopicExists();

            // Шаг 2: Загружаем все минуты из исходного топика
            log.info("📥 Шаг 1/3: Загрузка минут из топика {}...", SOURCE_TOPIC);
            List<SortedMinute> allMinutes = loadAllMinutes();
            log.info("   ✅ Загружено {} минут", String.format("%,d", allMinutes.size()));

            // Шаг 3: Сортируем по времени
            log.info("📊 Шаг 2/3: Сортировка {} минут по времени...", String.format("%,d", allMinutes.size()));
            allMinutes.sort(Comparator.comparing(m -> m.beginTime));
            log.info("   ✅ Сортировка завершена");

            // Шаг 4: Сохраняем в целевой топик
            log.info("💾 Шаг 3/3: Сохранение в топик {}...", TARGET_TOPIC);
            saveToKafka(allMinutes);

            long duration = System.currentTimeMillis() - startTime;
            log.info("✅ ========== SORT MINUTES JOB COMPLETED ==========");
            log.info("   📥 Загружено минут: {}", String.format("%,d", allMinutes.size()));
            log.info("   📤 Сохранено минут: {}", String.format("%,d", allMinutes.size()));
            log.info("   📁 Целевой топик: {}", TARGET_TOPIC);
            log.info("   ⏱️ Длительность: {} ms ({} сек)", duration, duration / 1000);
            log.info("");
            log.info("⚠️  ВАЖНО: Теперь закомментируйте @Component в классе SortMinutesJob!");
            log.info("   И запустите SkalzyhaySrednyy для симуляции.");

        } catch (Exception e) {
            log.error("❌ Ошибка при сортировке: {}", e.getMessage(), e);
        }
    }

    /**
     * Создаёт целевой топик с 1 партицией (для гарантии порядка)
     */
    private void ensureTopicExists() {
        Properties adminProps = new Properties();
        adminProps.put(AdminClientConfig.BOOTSTRAP_SERVERS_CONFIG, bootstrapServers);

        try (AdminClient admin = AdminClient.create(adminProps)) {
            Set<String> existingTopics = admin.listTopics().names().get(10, TimeUnit.SECONDS);

            if (existingTopics.contains(TARGET_TOPIC)) {
                log.info("   📝 Топик {} уже существует, удаляем для пересоздания...", TARGET_TOPIC);
                admin.deleteTopics(Collections.singletonList(TARGET_TOPIC)).all().get(10, TimeUnit.SECONDS);
                Thread.sleep(2000);
            }

            log.info("   📝 Создаю топик {} с 1 партицией...", TARGET_TOPIC);
            NewTopic newTopic = new NewTopic(TARGET_TOPIC, TARGET_PARTITIONS, REPLICATION_FACTOR);
            admin.createTopics(Collections.singletonList(newTopic)).all().get(10, TimeUnit.SECONDS);
            log.info("   ✅ Топик {} создан", TARGET_TOPIC);

            // Ждём распространения метаданных
            Thread.sleep(2000);

        } catch (Exception e) {
            log.warn("   ⚠️ Ошибка при создании топика: {}", e.getMessage());
        }
    }

    /**
     * Загружает все минуты из исходного топика
     */
    private List<SortedMinute> loadAllMinutes() {
        Properties props = new Properties();
        props.put(ConsumerConfig.BOOTSTRAP_SERVERS_CONFIG, bootstrapServers);
        props.put(ConsumerConfig.GROUP_ID_CONFIG, "sort-minutes-job-" + System.currentTimeMillis());
        props.put(ConsumerConfig.KEY_DESERIALIZER_CLASS_CONFIG, StringDeserializer.class.getName());
        props.put(ConsumerConfig.VALUE_DESERIALIZER_CLASS_CONFIG, StringDeserializer.class.getName());
        props.put(ConsumerConfig.AUTO_OFFSET_RESET_CONFIG, "earliest");
        props.put(ConsumerConfig.ENABLE_AUTO_COMMIT_CONFIG, "false");
        props.put(ConsumerConfig.FETCH_MAX_BYTES_CONFIG, "52428800"); // 50MB
        props.put(ConsumerConfig.MAX_PARTITION_FETCH_BYTES_CONFIG, "10485760"); // 10MB

        List<SortedMinute> allMinutes = new ArrayList<>();
        AtomicLong lastLogTime = new AtomicLong(System.currentTimeMillis());

        try (KafkaConsumer<String, String> consumer = new KafkaConsumer<>(props)) {
            consumer.subscribe(Collections.singletonList(SOURCE_TOPIC));

            boolean hasData = false;
            int emptyPolls = 0;
            int maxEmptyPolls = 10;

            while (emptyPolls < maxEmptyPolls) {
                ConsumerRecords<String, String> records = consumer.poll(Duration.ofSeconds(5));
                if (records.isEmpty()) {
                    emptyPolls++;
                    if (!hasData && emptyPolls == 1) {
                        log.info("   ⏳ Ожидание данных из топика {}...", SOURCE_TOPIC);
                    }
                } else {
                    emptyPolls = 0;
                    hasData = true;

                    for (ConsumerRecord<String, String> record : records) {
                        try {
                            JsonNode candle = objectMapper.readTree(record.value());

                            String symbol = candle.has("symbol") ? candle.get("symbol").asText() : null;
                            if (symbol == null) continue;

                            String beginStr = candle.has("begin") ? candle.get("begin").asText() : null;
                            if (beginStr == null) continue;

                            LocalDateTime beginTime = LocalDateTime.parse(beginStr,
                                    DateTimeFormatter.ofPattern("yyyy-MM-dd HH:mm:ss"));

                            SortedMinute minute = new SortedMinute();
                            minute.symbol = symbol;
                            minute.beginTime = beginTime;
                            minute.rawJson = record.value();
                            allMinutes.add(minute);

                            long size = allMinutes.size();
                            if (size % 500000 == 0) {
                                log.info("   📥 Загружено {} минут", String.format("%,d", size));
                            }
                        } catch (Exception e) {
                            log.debug("Error parsing minute: {}", e.getMessage());
                        }
                    }

                    long now = System.currentTimeMillis();
                    if (now - lastLogTime.get() > 5000 && allMinutes.size() > 0) {
                        lastLogTime.set(now);
                        log.info("   📥 Загружено {} минут (продолжаем...)", String.format("%,d", allMinutes.size()));
                    }
                }
            }

            if (!hasData) {
                log.error("   ❌ Топик {} пуст! Нет данных для сортировки.", SOURCE_TOPIC);
            }
        }

        return allMinutes;
    }

    /**
     * Сохраняет отсортированные минуты в целевой топик
     */
    private void saveToKafka(List<SortedMinute> allMinutes) {
        Properties props = new Properties();
        props.put(ProducerConfig.BOOTSTRAP_SERVERS_CONFIG, bootstrapServers);
        props.put(ProducerConfig.KEY_SERIALIZER_CLASS_CONFIG, StringSerializer.class.getName());
        props.put(ProducerConfig.VALUE_SERIALIZER_CLASS_CONFIG, StringSerializer.class.getName());
        props.put(ProducerConfig.ACKS_CONFIG, "1");
        props.put(ProducerConfig.BATCH_SIZE_CONFIG, 16384);
        props.put(ProducerConfig.LINGER_MS_CONFIG, 5);

        int batchSize = 1000;
        int totalSent = 0;
        long lastLogTime = System.currentTimeMillis();

        try (KafkaProducer<String, String> producer = new KafkaProducer<>(props)) {
            for (SortedMinute minute : allMinutes) {
                ProducerRecord<String, String> record = new ProducerRecord<>(
                        TARGET_TOPIC,
                        minute.symbol,
                        minute.rawJson
                );
                producer.send(record);
                totalSent++;

                if (totalSent % 50000 == 0) {
                    producer.flush();
                    log.info("   💾 Сохранено {} минут в топик {}", String.format("%,d", totalSent), TARGET_TOPIC);
                }

                long now = System.currentTimeMillis();
                if (now - lastLogTime > 5000 && totalSent % 10000 == 0) {
                    lastLogTime = now;
                    log.info("   💾 Прогресс: {}/{} минут", String.format("%,d", totalSent), String.format("%,d", allMinutes.size()));
                }
            }

            producer.flush();
            log.info("   ✅ Сохранено {} минут в топик {}", String.format("%,d", totalSent), TARGET_TOPIC);
        }
    }

    // ==================== ВНУТРЕННИЙ КЛАСС ====================

    private static class SortedMinute {
        String symbol;
        LocalDateTime beginTime;
        String rawJson;
    }
}