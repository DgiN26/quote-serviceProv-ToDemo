package com.example.Stochastic.sborka;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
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
import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.databind.ObjectMapper;
import java.time.Duration;
import java.time.LocalDateTime;
import java.time.format.DateTimeFormatter;
import java.util.*;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicLong;

/**
 * Сортирует минуты из одного топика Kafka в другой.
 * Читает из inputTopic, сортирует по времени begin, пишет в outputTopic.
 */
public class StockSortMinutesJob {

    private final ObjectMapper objectMapper = new ObjectMapper();
    private static final DateTimeFormatter DATE_FORMATTER =
            DateTimeFormatter.ofPattern("yyyy-MM-dd HH:mm:ss");

    private String bootstrapServers;
    private String inputTopic;
    private String outputTopic;
    private int partitions = 1;
    private short replicationFactor = 1;

    // Setters для конфигурации
    public void setBootstrapServers(String bootstrapServers) {
        this.bootstrapServers = bootstrapServers;
    }

    public void setInputTopic(String inputTopic) {
        this.inputTopic = inputTopic;
    }

    public void setOutputTopic(String outputTopic) {
        this.outputTopic = outputTopic;
    }

    public void setPartitions(int partitions) {
        this.partitions = partitions;
    }

    public void setReplicationFactor(short replicationFactor) {
        this.replicationFactor = replicationFactor;
    }

    /**
     * Сортирует минуты из входного топика и записывает в выходной.
     * Вызывается из оркестратора (НЕ через @PostConstruct).
     */
    public void sortFromKafka() {
        System.out.println("📊 ========== SORT MINUTES JOB (KAFKA → KAFKA) ==========");
        System.out.println("📋 Source topic: " + inputTopic);
        System.out.println("📤 Target topic: " + outputTopic);

        long startTime = System.currentTimeMillis();

        try {
            // Создаём выходной топик
            ensureTopicExists();

            // Загружаем все минуты из входного топика
            System.out.println("📥 Загрузка минут из топика " + inputTopic + "...");
            List<MinuteEntry> allMinutes = loadAllMinutes();
            System.out.println("   ✅ Загружено " + formatNumber(allMinutes.size()) + " минут");

            if (allMinutes.isEmpty()) {
                System.out.println("   ⚠️ Топик " + inputTopic + " пуст! Нечего сортировать.");
                return;
            }

            // Сортируем по времени
            System.out.println("📊 Сортировка " + formatNumber(allMinutes.size()) + " минут...");
            allMinutes.sort(Comparator.comparing(m -> m.beginTime));
            System.out.println("   ✅ Сортировка завершена");

            // Сохраняем в выходной топик
            System.out.println("💾 Сохранение в топик " + outputTopic + "...");
            saveToKafka(allMinutes);

            long duration = System.currentTimeMillis() - startTime;
            System.out.println("✅ Сортировка завершена за " + duration + " ms");

        } catch (Exception e) {
            System.err.println("❌ Ошибка при сортировке: " + e.getMessage());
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

            System.out.println("   📝 Создаю топик " + outputTopic);
            NewTopic newTopic = new NewTopic(outputTopic, partitions, replicationFactor);
            admin.createTopics(Collections.singletonList(newTopic)).all().get(10, TimeUnit.SECONDS);
            System.out.println("   ✅ Топик " + outputTopic + " создан");
            Thread.sleep(2000);

        } catch (Exception e) {
            System.err.println("   ⚠️ Ошибка при создании топика: " + e.getMessage());
        }
    }

    private List<MinuteEntry> loadAllMinutes() {
        Properties props = new Properties();
        props.put(ConsumerConfig.BOOTSTRAP_SERVERS_CONFIG, bootstrapServers);
        props.put(ConsumerConfig.GROUP_ID_CONFIG, "sort-minutes-loader-" + System.currentTimeMillis());
        props.put(ConsumerConfig.KEY_DESERIALIZER_CLASS_CONFIG, StringDeserializer.class.getName());
        props.put(ConsumerConfig.VALUE_DESERIALIZER_CLASS_CONFIG, StringDeserializer.class.getName());
        props.put(ConsumerConfig.AUTO_OFFSET_RESET_CONFIG, "earliest");
        props.put(ConsumerConfig.ENABLE_AUTO_COMMIT_CONFIG, "false");
        props.put(ConsumerConfig.FETCH_MAX_BYTES_CONFIG, "52428800");

        List<MinuteEntry> allMinutes = new ArrayList<>();

        try (KafkaConsumer<String, String> consumer = new KafkaConsumer<>(props)) {
            consumer.subscribe(Collections.singletonList(inputTopic));

            int emptyPolls = 0;
            int maxEmptyPolls = 10;

            while (emptyPolls < maxEmptyPolls) {
                ConsumerRecords<String, String> records = consumer.poll(Duration.ofSeconds(5));
                if (records.isEmpty()) {
                    emptyPolls++;
                    continue;
                }

                emptyPolls = 0;

                for (ConsumerRecord<String, String> record : records) {
                    try {
                        JsonNode candle = objectMapper.readTree(record.value());

                        String symbol = candle.has("symbol") ? candle.get("symbol").asText() : null;
                        String beginStr = candle.has("begin") ? candle.get("begin").asText() : null;
                        if (symbol == null || beginStr == null) continue;

                        LocalDateTime beginTime = LocalDateTime.parse(beginStr, DATE_FORMATTER);

                        MinuteEntry entry = new MinuteEntry();
                        entry.symbol = symbol;
                        entry.beginTime = beginTime;
                        entry.key = record.key();
                        entry.value = record.value();
                        allMinutes.add(entry);

                    } catch (Exception e) {
                        // пропускаем битые сообщения
                    }
                }
            }
        }

        return allMinutes;
    }

    private void saveToKafka(List<MinuteEntry> allMinutes) {
        Properties props = new Properties();
        props.put(ProducerConfig.BOOTSTRAP_SERVERS_CONFIG, bootstrapServers);
        props.put(ProducerConfig.KEY_SERIALIZER_CLASS_CONFIG, StringSerializer.class.getName());
        props.put(ProducerConfig.VALUE_SERIALIZER_CLASS_CONFIG, StringSerializer.class.getName());
        props.put(ProducerConfig.ACKS_CONFIG, "1");
        props.put(ProducerConfig.BATCH_SIZE_CONFIG, 16384);
        props.put(ProducerConfig.LINGER_MS_CONFIG, 5);

        int totalSent = 0;

        try (KafkaProducer<String, String> producer = new KafkaProducer<>(props)) {
            for (MinuteEntry minute : allMinutes) {
                ProducerRecord<String, String> record = new ProducerRecord<>(
                        outputTopic,
                        minute.key,
                        minute.value
                );
                producer.send(record);
                totalSent++;
            }
            producer.flush();
            System.out.println("   ✅ Сохранено " + formatNumber(totalSent) + " минут в топик " + outputTopic);
        }
    }

    private String formatNumber(long number) {
        return String.format("%,d", number);
    }

    // Внутренний класс для хранения минуты с ключом и значением
    private static class MinuteEntry {
        String symbol;
        LocalDateTime beginTime;
        String key;
        String value;
    }
}