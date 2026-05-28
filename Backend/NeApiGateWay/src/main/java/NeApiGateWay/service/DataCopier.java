package NeApiGateWay.service;

import NeApiGateWay.config.KafkaConfig;
import NeApiGateWay.logging.Logger;
import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.clients.consumer.ConsumerRecords;
import org.apache.kafka.clients.consumer.KafkaConsumer;
import org.apache.kafka.clients.producer.KafkaProducer;
import org.apache.kafka.clients.producer.ProducerRecord;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.stereotype.Service;

import java.time.Duration;
import java.time.LocalDate;
import java.time.LocalDateTime;
import java.time.format.DateTimeFormatter;
import java.util.Collections;
import java.util.List;
import java.util.concurrent.atomic.AtomicLong;

@Service
public class DataCopier {

    private final Logger log = Logger.getLogger(DataCopier.class);
    private final KafkaConfig kafkaConfig;
    private final ObjectMapper objectMapper;

    @Value("${gateway.poll-timeout-empty-polls:10}")
    private int maxEmptyPolls;

    // ИЗМЕНЕНО: источник данных
    private static final String SOURCE_TOPIC = "market.raw.quotes";
    private static final DateTimeFormatter DATE_FORMATTER =
            DateTimeFormatter.ofPattern("yyyy-MM-dd HH:mm:ss");

    public DataCopier(KafkaConfig kafkaConfig) {
        this.kafkaConfig = kafkaConfig;
        this.objectMapper = new ObjectMapper();
    }

    /**
     * Публичный статический метод для получения имени топика-источника
     */
    public static String getSourceTopic() {
        return SOURCE_TOPIC;
    }

    /**
     * Копирует данные из топика quotes_stocks в персональный топик пользователя.
     */
    public void copyQuotesToUserTopic(
            String userId,
            List<String> instruments,
            LocalDate fromDate,
            LocalDate tillDate) {

        String targetTopic = userId;
        String consumerGroupId = "data-copier-" + System.currentTimeMillis();

        log.info("📥 Начало копирования данных:");
        log.info("   📋 Source:      {}", SOURCE_TOPIC);
        log.info("   📤 Target:      {}", targetTopic);
        log.info("   📋 Instruments: {}", instruments);
        log.info("   📅 Period:      {} → {}", fromDate, tillDate);

        AtomicLong copiedCount = new AtomicLong(0);
        AtomicLong skippedCount = new AtomicLong(0);
        long startTime = System.currentTimeMillis();

        try (KafkaConsumer<String, String> consumer =
                     new KafkaConsumer<>(kafkaConfig.createConsumerProperties(consumerGroupId));
             KafkaProducer<String, String> producer =
                     new KafkaProducer<>(kafkaConfig.createProducerProperties())) {

            consumer.subscribe(Collections.singletonList(SOURCE_TOPIC));

            int emptyPolls = 0;
            boolean hasData = false;
            long lastLogTime = System.currentTimeMillis();

            while (emptyPolls < maxEmptyPolls) {
                ConsumerRecords<String, String> records = consumer.poll(Duration.ofSeconds(2));

                if (records.isEmpty()) {
                    emptyPolls++;
                    if (!hasData && emptyPolls == 1) {
                        log.info("   ⏳ Ожидание данных из топика {}...", SOURCE_TOPIC);
                    }
                    continue;
                }

                emptyPolls = 0;
                hasData = true;

                for (ConsumerRecord<String, String> record : records) {
                    try {
                        JsonNode candle = objectMapper.readTree(record.value());

                        String symbol = candle.has("symbol") ? candle.get("symbol").asText() : null;
                        if (symbol == null || !instruments.contains(symbol)) {
                            skippedCount.incrementAndGet();
                            continue;
                        }

                        String beginStr = candle.has("begin") ? candle.get("begin").asText() : null;
                        if (beginStr == null) {
                            skippedCount.incrementAndGet();
                            continue;
                        }

                        LocalDateTime candleTime = LocalDateTime.parse(beginStr, DATE_FORMATTER);
                        LocalDate candleDate = candleTime.toLocalDate();

                        if (candleDate.isBefore(fromDate) || candleDate.isAfter(tillDate)) {
                            skippedCount.incrementAndGet();
                            continue;
                        }

                        ProducerRecord<String, String> producerRecord =
                                new ProducerRecord<>(targetTopic, record.key(), record.value());
                        producer.send(producerRecord);
                        copiedCount.incrementAndGet();

                        long now = System.currentTimeMillis();
                        if (now - lastLogTime > 5000 && copiedCount.get() > 0) {
                            lastLogTime = now;
                            log.progress("Скопировано: {}, пропущено: {}",
                                    String.format("%,d", copiedCount.get()),
                                    String.format("%,d", skippedCount.get()));
                        }

                    } catch (Exception e) {
                        log.debug("Ошибка при обработке сообщения: {}", e.getMessage());
                        skippedCount.incrementAndGet();
                    }
                }
            }

            producer.flush();

            long duration = System.currentTimeMillis() - startTime;
            log.info("");
            log.success("Копирование завершено");
            log.stat("📥 Скопировано сообщений", String.format("%,d", copiedCount.get()));
            log.stat("⏭️  Пропущено", String.format("%,d", skippedCount.get()));
            log.stat("⏱️  Время копирования", String.format("%,d ms (%d sec)", duration, duration / 1000));

            if (!hasData) {
                log.warning("Топик {} пуст или не содержит данных за указанный период", SOURCE_TOPIC);
            }

        } catch (Exception e) {
            log.error("Ошибка при копировании данных: {}", e.getMessage(), e);
        }
    }
}