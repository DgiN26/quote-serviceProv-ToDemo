package com.example.aggregation;

import com.fasterxml.jackson.core.JsonFactory;
import com.fasterxml.jackson.core.JsonParser;
import com.fasterxml.jackson.core.JsonToken;
import org.apache.kafka.clients.consumer.ConsumerConfig;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.clients.consumer.ConsumerRecords;
import org.apache.kafka.clients.consumer.KafkaConsumer;
import org.apache.kafka.clients.producer.KafkaProducer;
import org.apache.kafka.clients.producer.ProducerConfig;
import org.apache.kafka.clients.producer.ProducerRecord;
import org.apache.kafka.common.serialization.StringDeserializer;
import org.apache.kafka.common.serialization.StringSerializer;

import java.time.Duration;
import java.time.LocalDate;
import java.time.LocalDateTime;
import java.time.format.DateTimeFormatter;
import java.util.*;
import java.util.concurrent.ConcurrentHashMap;
import org.apache.kafka.clients.admin.AdminClient;
import org.apache.kafka.clients.admin.AdminClientConfig;
import org.apache.kafka.clients.admin.NewTopic;
import java.util.Set;
import java.util.Collections;

public class DailyAggregator {

    private static final DateTimeFormatter DT_FMT = DateTimeFormatter.ofPattern("yyyy-MM-dd HH:mm:ss");

    private final String bootstrapServers;
    private final KafkaProducer<String, String> producer;
    private final Map<String, DailyCandle> candles = new ConcurrentHashMap<>();
    private final Map<String, String> lastDatePerKey = new ConcurrentHashMap<>();
    private volatile boolean running = true;
    private final Set<String> createdTopics = ConcurrentHashMap.newKeySet();

    public DailyAggregator(String bootstrapServers) {
        this.bootstrapServers = bootstrapServers;

        Properties props = new Properties();
        props.put(ProducerConfig.BOOTSTRAP_SERVERS_CONFIG, bootstrapServers);
        props.put(ProducerConfig.KEY_SERIALIZER_CLASS_CONFIG, StringSerializer.class.getName());
        props.put(ProducerConfig.VALUE_SERIALIZER_CLASS_CONFIG, StringSerializer.class.getName());
        props.put(ProducerConfig.ACKS_CONFIG, "1");
        this.producer = new KafkaProducer<>(props);
    }

    public void stop() {
        running = false;
        producer.close();
    }

    private Thread thread;

    public void start() {
        running = true;
        thread = new Thread(this::poll);
        thread.start();
    }

    private void poll() {
        Properties props = new Properties();
        props.put(ConsumerConfig.BOOTSTRAP_SERVERS_CONFIG, bootstrapServers);
        props.put(ConsumerConfig.GROUP_ID_CONFIG, "agg-daily");
        props.put(ConsumerConfig.KEY_DESERIALIZER_CLASS_CONFIG, StringDeserializer.class.getName());
        props.put(ConsumerConfig.VALUE_DESERIALIZER_CLASS_CONFIG, StringDeserializer.class.getName());
        props.put(ConsumerConfig.AUTO_OFFSET_RESET_CONFIG, "earliest");
        props.put(ConsumerConfig.ENABLE_AUTO_COMMIT_CONFIG, "true");

        try (KafkaConsumer<String, String> consumer = new KafkaConsumer<>(props)) {
            consumer.subscribe(java.util.regex.Pattern.compile("market\\.hourly\\..*"));

            while (running) {
                ConsumerRecords<String, String> records = consumer.poll(Duration.ofSeconds(1));
                if (records.isEmpty()) continue;

                for (ConsumerRecord<String, String> r : records) {
                    String strategy = r.topic().replace("market.hourly.", "");
                    processHourly(r.value(), strategy);
                }
            }
        }
    }

    private void processHourly(String json, String strategy) {
        HourlyData data = parseHourly(json);
        if (data == null) return;

        String dayKey = strategy + "_" + data.symbol + "_" + data.date;

        DailyCandle candle = candles.computeIfAbsent(dayKey, k -> new DailyCandle());
        boolean isNew = candle.count == 0;

        if (isNew) {
            candle.open = data.open;
            candle.symbol = data.symbol;
            candle.strategy = strategy;
            candle.date = data.date;
        }
        candle.high = Math.max(candle.high, data.high);
        candle.low = isNew ? data.low : Math.min(candle.low, data.low);
        candle.close = data.close;
        candle.volume += data.volume;
        candle.count++;

        String lastDate = lastDatePerKey.get(dayKey);
        if (lastDate != null && !lastDate.equals(data.date)) {
            sendDailyCandle(candle);
            candles.remove(dayKey);
        }
        lastDatePerKey.put(dayKey, data.date);
    }

    private void sendDailyCandle(DailyCandle candle) {
        String topic = "market.daily." + candle.strategy.toLowerCase();
        ensureTopicExists(topic);
        String json = String.format(java.util.Locale.US,
                "{\"s\":\"%s\",\"o\":%.6f,\"h\":%.6f,\"l\":%.6f,\"c\":%.6f,\"v\":%d,\"d\":\"%s\",\"n\":%d}",
                candle.symbol, candle.open, candle.high, candle.low, candle.close,
                candle.volume, candle.date, candle.count);

        producer.send(new ProducerRecord<>(topic, candle.symbol, json));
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

    private HourlyData parseHourly(String json) {
        try (JsonParser parser = new JsonFactory().createParser(json)) {
            HourlyData data = new HourlyData();
            while (parser.nextToken() != JsonToken.END_OBJECT) {
                if (parser.currentToken() == JsonToken.FIELD_NAME) {
                    String field = parser.currentName();
                    parser.nextToken();
                    switch (field) {
                        case "s": data.symbol = parser.getText(); break;
                        case "o": data.open = parser.getDoubleValue(); break;
                        case "h": data.high = parser.getDoubleValue(); break;
                        case "l": data.low = parser.getDoubleValue(); break;
                        case "c": data.close = parser.getDoubleValue(); break;
                        case "v": data.volume = parser.getLongValue(); break;
                        case "b":
                            LocalDateTime time = LocalDateTime.parse(parser.getText(), DT_FMT);
                            data.date = time.toLocalDate().toString();
                            break;
                        default: parser.skipChildren();
                    }
                }
            }
            return (data.symbol != null) ? data : null;
        } catch (Exception e) {
            return null;
        }
    }

    private static class DailyCandle {
        String symbol, strategy, date;
        double open, high = Double.MIN_VALUE, low = Double.MAX_VALUE, close;
        long volume;
        int count;
    }

    private static class HourlyData {
        String symbol, date;
        double open, high, low, close;
        long volume;
    }
}