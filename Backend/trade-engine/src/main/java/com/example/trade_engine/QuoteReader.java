package com.example.trade_engine;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.core.JsonFactory;
import com.fasterxml.jackson.core.JsonParser;
import com.fasterxml.jackson.core.JsonToken;
import com.fasterxml.jackson.databind.ObjectMapper;
import org.apache.kafka.clients.consumer.ConsumerConfig;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.clients.consumer.ConsumerRecords;
import org.apache.kafka.clients.consumer.KafkaConsumer;
import org.apache.kafka.common.TopicPartition;
import org.apache.kafka.common.serialization.StringDeserializer;

import java.time.Duration;
import java.time.LocalDateTime;
import java.time.format.DateTimeFormatter;
import java.util.*;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.stream.Collectors;

public class QuoteReader {

    private static final DateTimeFormatter FMT = DateTimeFormatter.ofPattern("yyyy-MM-dd HH:mm:ss");
    private static final DateTimeFormatter DT_FMT = DateTimeFormatter.ofPattern("yyyy-MM-dd HH:mm:ss");

    private final String bootstrapServers;
    private final String topic;
    private final PartitionResolver partitionResolver;
    private final ObjectMapper mapper = new ObjectMapper();
    private final ExecutorService executor;

    public QuoteReader(String bootstrapServers, String topic, int totalPartitions) {
        this.bootstrapServers = bootstrapServers;
        this.topic = topic;
        this.partitionResolver = new PartitionResolver(totalPartitions);
        this.executor = Executors.newFixedThreadPool(
                Math.min(Runtime.getRuntime().availableProcessors(), 8)
        );
    }

    public List<MinuteBar> readQuotes(List<String> symbols, String fromDate, String toDate) {
        Set<Integer> partitions = partitionResolver.resolveAll(symbols);
        Set<String> symbolSet = new HashSet<>(symbols);

        log("Читаю " + partitions.size() + " партиций параллельно...");

        // Каждая партиция — в отдельном потоке со своим Consumer'ом
        List<CompletableFuture<List<MinuteBar>>> futures = partitions.stream()
                .map(p -> CompletableFuture.supplyAsync(
                        () -> readPartition(p, symbolSet, fromDate, toDate), executor))
                .collect(Collectors.toList());

        List<MinuteBar> allBars = futures.stream()
                .map(CompletableFuture::join)
                .flatMap(List::stream)
                .distinct()
                .collect(Collectors.toList());

        //allBars.sort(Comparator.comparing(MinuteBar::getBeginTime));

        log("✅ Прочитано " + formatNumber(allBars.size()) + " минут из " + partitions.size() + " партиций");
        return allBars;
    }

    private List<MinuteBar> readPartition(int partition, Set<String> targetSymbols,
                                          String fromDate, String toDate) {
        Properties props = new Properties();
        props.put(ConsumerConfig.BOOTSTRAP_SERVERS_CONFIG, bootstrapServers);
        props.put(ConsumerConfig.GROUP_ID_CONFIG, "qr-p" + partition);
        props.put(ConsumerConfig.KEY_DESERIALIZER_CLASS_CONFIG, StringDeserializer.class.getName());
        props.put(ConsumerConfig.VALUE_DESERIALIZER_CLASS_CONFIG, StringDeserializer.class.getName());
        props.put(ConsumerConfig.AUTO_OFFSET_RESET_CONFIG, "earliest");
        props.put(ConsumerConfig.ENABLE_AUTO_COMMIT_CONFIG, "false");
        props.put(ConsumerConfig.FETCH_MAX_BYTES_CONFIG, "104857600");
        props.put(ConsumerConfig.MAX_POLL_RECORDS_CONFIG, "50000");

        List<MinuteBar> bars = new ArrayList<>();

        try (KafkaConsumer<String, String> consumer = new KafkaConsumer<>(props)) {
            TopicPartition tp = new TopicPartition(topic, partition);
            consumer.assign(Collections.singletonList(tp));
            consumer.seekToBeginning(Collections.singletonList(tp));

            // Переиспользуем парсер для экономии
            com.fasterxml.jackson.core.JsonFactory factory = mapper.getFactory();

            int empty = 0;
            while (empty < 3) {
                ConsumerRecords<String, String> records = consumer.poll(Duration.ofSeconds(2));
                if (records.isEmpty()) {
                    empty++;
                    continue;
                }
                empty = 0;
                for (ConsumerRecord<String, String> r : records) {
                    try {
                        MinuteBar bar = parseMinuteBar(factory, r.value(), targetSymbols, fromDate, toDate);
                        if (bar != null) {
                            bars.add(bar);
                        }
                    } catch (Exception ignored) {}
                }
            }
        }
        return bars;
    }

    /**
     * Парсит одну минутную свечу streaming-парсером.
     * Возвращает null, если символ не подходит или дата вне диапазона.
     * НОЛЬ аллокаций JsonNode.
     */
    private MinuteBar parseMinuteBar(com.fasterxml.jackson.core.JsonFactory factory,
                                     String json,
                                     Set<String> targetSymbols,
                                     String fromDate, String toDate) {
        String symbol = null;
        String begin = null;
        double open = Double.NaN, close = Double.NaN, high = Double.NaN, low = Double.NaN;
        long volume = 0;

        try (com.fasterxml.jackson.core.JsonParser parser = factory.createParser(json)) {
            while (parser.nextToken() != com.fasterxml.jackson.core.JsonToken.END_OBJECT) {
                if (parser.currentToken() == com.fasterxml.jackson.core.JsonToken.FIELD_NAME) {
                    String field = parser.currentName();
                    parser.nextToken();
                    switch (field) {
                        case "s": symbol = parser.getText(); break;
                        case "b": begin = parser.getText(); break;
                        case "o": open = parser.getDoubleValue(); break;
                        case "c": close = parser.getDoubleValue(); break;
                        case "h": high = parser.getDoubleValue(); break;
                        case "l": low = parser.getDoubleValue(); break;
                        case "v": volume = parser.getLongValue(); break;
                        default: parser.skipChildren(); // пропускаем неизвестные поля
                    }
                }
            }
        } catch (Exception e) {
            return null;
        }

        // Проверки после парсинга
        if (symbol == null || begin == null) return null;
        if (!targetSymbols.contains(symbol)) return null;
        if (fromDate != null && begin.compareTo(fromDate) < 0) return null;
        if (toDate != null && begin.compareTo(toDate + " 23:59:59") > 0) return null;

        MinuteBar bar = new MinuteBar();
        bar.setSymbol(symbol);
        bar.setBeginTime(LocalDateTime.parse(begin, DT_FMT));
        bar.setOpen(open);
        bar.setClose(close);
        bar.setHigh(high);
        bar.setLow(low);
        bar.setVolume(volume);
        return bar;
    }

    private String formatNumber(long n) {
        return String.format("%,d", n).replace(',', ' ');
    }

    private void log(String msg) {
        System.out.println(LocalDateTime.now().format(FMT) + "  [QuoteReader] " + msg);
    }

    public static class MinuteBar {
        private String symbol;
        private LocalDateTime beginTime;
        private double open, close, high, low;
        private long volume;

        public String getSymbol() { return symbol; }
        public void setSymbol(String symbol) { this.symbol = symbol; }

        public LocalDateTime getBeginTime() { return beginTime; }
        public void setBeginTime(LocalDateTime beginTime) { this.beginTime = beginTime; }

        public double getOpen() { return open; }
        public void setOpen(double open) { this.open = open; }

        public double getClose() { return close; }
        public void setClose(double close) { this.close = close; }

        public double getHigh() { return high; }
        public void setHigh(double high) { this.high = high; }

        public double getLow() { return low; }
        public void setLow(double low) { this.low = low; }

        public long getVolume() { return volume; }
        public void setVolume(long volume) { this.volume = volume; }

        @Override
        public boolean equals(Object o) {
            if (this == o) return true;
            if (!(o instanceof MinuteBar)) return false;
            MinuteBar that = (MinuteBar) o;
            return Objects.equals(symbol, that.symbol) &&
                    Objects.equals(beginTime, that.beginTime);
        }

        @Override
        public int hashCode() {
            return Objects.hash(symbol, beginTime);
        }
    }
}