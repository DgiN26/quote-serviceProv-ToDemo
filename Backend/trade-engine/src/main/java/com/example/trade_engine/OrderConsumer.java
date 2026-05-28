package com.example.trade_engine;

import com.fasterxml.jackson.databind.ObjectMapper;
import org.apache.kafka.clients.admin.AdminClient;
import org.apache.kafka.clients.admin.AdminClientConfig;
import org.apache.kafka.clients.admin.NewTopic;
import org.apache.kafka.clients.consumer.ConsumerConfig;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.clients.consumer.ConsumerRecords;
import org.apache.kafka.clients.consumer.KafkaConsumer;
import org.apache.kafka.common.serialization.StringDeserializer;

import java.time.Duration;
import java.time.LocalDateTime;
import java.time.format.DateTimeFormatter;
import java.util.Collections;
import java.util.Properties;
import java.util.Set;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;

/**
 * Читает заказы из market.orders и передаёт их в QuoteProcessor.
 * Работает в отдельном потоке.
 */
public class OrderConsumer {

    private static final DateTimeFormatter FMT = DateTimeFormatter.ofPattern("yyyy-MM-dd HH:mm:ss");

    private final String bootstrapServers;
    private final String ordersTopic;
    private final QuoteProcessor processor;
    private final ObjectMapper mapper = new ObjectMapper();
    private final ExecutorService executor = Executors.newSingleThreadExecutor();
    private volatile boolean running = false;

    public OrderConsumer(String bootstrapServers, String rawTopic, int totalPartitions) {
        this.bootstrapServers = bootstrapServers;
        this.ordersTopic = "market.orders";
        this.processor = new QuoteProcessor(bootstrapServers, rawTopic, totalPartitions);
    }

    public void start() {
        ensureTopicExists();
        running = true;
        executor.submit(this::poll);
        log("🔄 OrderConsumer запущен, слушает " + ordersTopic);
    }

    public void stop() {
        running = false;
        executor.shutdown();
        processor.close();
        log("🛑 OrderConsumer остановлен");
    }

    private void ensureTopicExists() {
        Properties props = new Properties();
        props.put(AdminClientConfig.BOOTSTRAP_SERVERS_CONFIG, bootstrapServers);
        try (AdminClient admin = AdminClient.create(props)) {
            Set<String> topics = admin.listTopics().names().get();
            if (!topics.contains(ordersTopic)) {
                admin.createTopics(Collections.singletonList(
                        new NewTopic(ordersTopic, 4, (short) 1)
                )).all().get();
                log("📝 Топик " + ordersTopic + " создан");
            }
        } catch (Exception e) {
            log("⚠️ Не удалось создать топик " + ordersTopic + ": " + e.getMessage());
        }
    }

    private void poll() {
        Properties props = new Properties();
        props.put(ConsumerConfig.BOOTSTRAP_SERVERS_CONFIG, bootstrapServers);
        props.put(ConsumerConfig.GROUP_ID_CONFIG, "order-consumer");
        props.put(ConsumerConfig.KEY_DESERIALIZER_CLASS_CONFIG, StringDeserializer.class.getName());
        props.put(ConsumerConfig.VALUE_DESERIALIZER_CLASS_CONFIG, StringDeserializer.class.getName());
        props.put(ConsumerConfig.AUTO_OFFSET_RESET_CONFIG, "earliest");
        props.put(ConsumerConfig.ENABLE_AUTO_COMMIT_CONFIG, "true");

        try (KafkaConsumer<String, String> consumer = new KafkaConsumer<>(props)) {
            consumer.subscribe(Collections.singletonList(ordersTopic));

            while (running) {
                ConsumerRecords<String, String> records = consumer.poll(Duration.ofSeconds(1));
                if (records.isEmpty()) continue;

                for (ConsumerRecord<String, String> record : records) {
                    // Пропускаем пустые сообщения
                    if (record.value() == null || record.value().isBlank()) continue;

                    try {
                        TradeRequest request = mapper.readValue(record.value(), TradeRequest.class);
                        log("📨 Получен заказ: " + request.getOrderId());
                        processor.process(request);
                    } catch (Exception e) {
                        log("❌ Ошибка обработки заказа: " + e.getMessage());
                    }
                }
            }
        }
    }

    private void log(String msg) {
        System.out.println(LocalDateTime.now().format(FMT) + "  [OrderConsumer] " + msg);
    }
}