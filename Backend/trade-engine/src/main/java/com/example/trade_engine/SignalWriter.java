/*
package com.example.trade_engine;

import org.apache.kafka.clients.admin.AdminClient;
import org.apache.kafka.clients.admin.AdminClientConfig;
import org.apache.kafka.clients.admin.NewTopic;
import org.apache.kafka.clients.producer.KafkaProducer;
import org.apache.kafka.clients.producer.ProducerConfig;
import org.apache.kafka.clients.producer.ProducerRecord;
import org.apache.kafka.common.serialization.StringSerializer;

import java.time.format.DateTimeFormatter;
import java.util.*;
import java.util.concurrent.ConcurrentHashMap;

public class SignalWriter {

    private static final DateTimeFormatter DT_FMT = DateTimeFormatter.ofPattern("yyyy-MM-dd HH:mm:ss");

    private final String bootstrapServers;
    private final KafkaProducer<String, String> producer;
    private final Set<String> createdTopics = ConcurrentHashMap.newKeySet();

    public SignalWriter(String bootstrapServers) {
        this.bootstrapServers = bootstrapServers;
        Properties props = new Properties();
        props.put(ProducerConfig.BOOTSTRAP_SERVERS_CONFIG, bootstrapServers);
        props.put(ProducerConfig.KEY_SERIALIZER_CLASS_CONFIG, StringSerializer.class.getName());
        props.put(ProducerConfig.VALUE_SERIALIZER_CLASS_CONFIG, StringSerializer.class.getName());
        props.put(ProducerConfig.ACKS_CONFIG, "1");
        props.put(ProducerConfig.BATCH_SIZE_CONFIG, "65536");      // 64KB
        props.put(ProducerConfig.LINGER_MS_CONFIG, "50");          // ждём 50мс для батча
        props.put(ProducerConfig.COMPRESSION_TYPE_CONFIG, "gzip"); // сжатие
        this.producer = new KafkaProducer<>(props);
    }

    */
/**
     * Отправляет один бар (для совместимости).
     *//*

    public boolean send(String symbol, String strategy, String orderId, QuoteReader.MinuteBar bar) {
        String topic = "market.signals." + strategy.toLowerCase();
        ensureTopicExists(topic);

        String json = formatBar(orderId, strategy, symbol, bar);
        try {
            producer.send(new ProducerRecord<>(topic, symbol, json));
            return true;
        } catch (Exception e) {
            return false;
        }
    }

    */
/**
     * Отправляет все бары одним батчем — значительно быстрее.
     *//*

    public int sendBatch(String strategy, String orderId, List<QuoteReader.MinuteBar> bars) {
        String topic = "market.signals." + strategy.toLowerCase();
        ensureTopicExists(topic);

        int count = 0;
        for (QuoteReader.MinuteBar bar : bars) {
            String json = formatBar(orderId, strategy, bar.getSymbol(), bar);
            producer.send(new ProducerRecord<>(topic, bar.getSymbol(), json));
            count++;
        }
        producer.flush();  // ждём отправки всего батча
        return count;
    }

    private String formatBar(String orderId, String strategy, String symbol, QuoteReader.MinuteBar bar) {
        return String.format(java.util.Locale.US,
                "{\"orderId\":\"%s\",\"strategy\":\"%s\",\"s\":\"%s\"," +
                        "\"o\":%.6f,\"c\":%.6f,\"h\":%.6f,\"l\":%.6f,\"v\":%d," +
                        "\"b\":\"%s\"}",
                orderId, strategy, symbol,
                bar.getOpen(), bar.getClose(), bar.getHigh(), bar.getLow(), bar.getVolume(),
                bar.getBeginTime().format(DT_FMT));
    }

    private void ensureTopicExists(String topic) {
        if (createdTopics.contains(topic)) return;
        Properties props = new Properties();
        props.put(AdminClientConfig.BOOTSTRAP_SERVERS_CONFIG, bootstrapServers);
        try (AdminClient admin = AdminClient.create(props)) {
            Set<String> topics = admin.listTopics().names().get();
            if (!topics.contains(topic)) {
                admin.createTopics(Collections.singletonList(
                        new NewTopic(topic, 4, (short) 1)
                )).all().get();
            }
            createdTopics.add(topic);
        } catch (Exception ignored) {
            createdTopics.add(topic);
        }
    }

    public void close() {
        producer.flush();
        producer.close();
    }
}*/

package com.example.trade_engine;

import org.apache.kafka.clients.admin.AdminClient;
import org.apache.kafka.clients.admin.AdminClientConfig;
import org.apache.kafka.clients.admin.NewTopic;
import org.apache.kafka.clients.producer.KafkaProducer;
import org.apache.kafka.clients.producer.ProducerConfig;
import org.apache.kafka.clients.producer.ProducerRecord;
import org.apache.kafka.common.serialization.StringSerializer;

import java.time.format.DateTimeFormatter;
import java.util.*;
import java.util.concurrent.ConcurrentHashMap;

public class SignalWriter {

    private static final DateTimeFormatter DT_FMT = DateTimeFormatter.ofPattern("yyyy-MM-dd HH:mm:ss");
    private static final int BATCH_SIZE = 1000;  // минут в одном JSON-массиве

    private final String bootstrapServers;
    private final KafkaProducer<String, String> producer;
    private final Set<String> createdTopics = ConcurrentHashMap.newKeySet();

    public SignalWriter(String bootstrapServers) {
        this.bootstrapServers = bootstrapServers;
        Properties props = new Properties();
        props.put(ProducerConfig.BOOTSTRAP_SERVERS_CONFIG, bootstrapServers);
        props.put(ProducerConfig.KEY_SERIALIZER_CLASS_CONFIG, StringSerializer.class.getName());
        props.put(ProducerConfig.VALUE_SERIALIZER_CLASS_CONFIG, StringSerializer.class.getName());
        props.put(ProducerConfig.ACKS_CONFIG, "1");
        props.put(ProducerConfig.BATCH_SIZE_CONFIG, "131072");     // 128KB
        props.put(ProducerConfig.LINGER_MS_CONFIG, "10");
        props.put(ProducerConfig.COMPRESSION_TYPE_CONFIG, "gzip");
        props.put(ProducerConfig.BUFFER_MEMORY_CONFIG, "268435456");  // 256MB
        this.producer = new KafkaProducer<>(props);
    }

    /**
     * Отправляет все бары, сгруппированные в JSON-массивы по BATCH_SIZE штук.
     * 500 000 баров → 500 сообщений вместо 500 000.
     */
    public int sendBatch(String strategy, String orderId, List<QuoteReader.MinuteBar> bars) {
        String topic = "market.minutes";
        ensureTopicExists(topic);

        int totalSent = 0;
        StringBuilder batch = new StringBuilder();
        int count = 0;

        for (QuoteReader.MinuteBar bar : bars) {
            if (count == 0) {
                batch.setLength(0);
                batch.append("[");
            } else {
                batch.append(",");
            }

            batch.append(formatSingleBar(orderId, strategy, bar.getSymbol(), bar));
            count++;

            if (count >= BATCH_SIZE) {
                batch.append("]");
                producer.send(new ProducerRecord<>(topic, bar.getSymbol(), batch.toString()));
                totalSent += count;
                count = 0;
            }
        }

        // Остаток
        if (count > 0) {
            batch.append("]");
            producer.send(new ProducerRecord<>(topic, "batch", batch.toString()));
            totalSent += count;
        }

        producer.flush();
        return totalSent;
    }

    private String formatSingleBar(String orderId, String strategy, String symbol, QuoteReader.MinuteBar bar) {
        return String.format(java.util.Locale.US,
                "{\"orderId\":\"%s\",\"strategy\":\"%s\",\"s\":\"%s\"," +
                        "\"o\":%.6f,\"c\":%.6f,\"h\":%.6f,\"l\":%.6f,\"v\":%d," +
                        "\"b\":\"%s\"}",
                orderId, strategy, symbol,
                bar.getOpen(), bar.getClose(), bar.getHigh(), bar.getLow(), bar.getVolume(),
                bar.getBeginTime().format(DT_FMT));
    }

    private void ensureTopicExists(String topic) {
        if (createdTopics.contains(topic)) return;
        Properties props = new Properties();
        props.put(AdminClientConfig.BOOTSTRAP_SERVERS_CONFIG, bootstrapServers);
        try (AdminClient admin = AdminClient.create(props)) {
            Set<String> topics = admin.listTopics().names().get();
            if (!topics.contains(topic)) {
                admin.createTopics(Collections.singletonList(
                        new NewTopic(topic, 4, (short) 1)
                )).all().get();
            }
            createdTopics.add(topic);
        } catch (Exception ignored) {
            createdTopics.add(topic);
        }
    }

    public void close() {
        producer.flush();
        producer.close();
    }
}


