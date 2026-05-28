// Файл: StockSortMinutesJob.java
// Путь: com.example.quote_service.kafka.SkalzyhaySrednyy.StockSortMinutesJob

package com.example.quote_service.kafka.SkalzyhaySrednyy;

import com.fasterxml.jackson.core.JsonFactory;
import com.fasterxml.jackson.core.JsonParser;
import com.fasterxml.jackson.core.JsonToken;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.databind.SerializationFeature;
import com.fasterxml.jackson.datatype.jsr310.JavaTimeModule;
import org.apache.kafka.clients.admin.AdminClient;
import org.apache.kafka.clients.admin.AdminClientConfig;
import org.apache.kafka.clients.admin.NewTopic;
import org.apache.kafka.clients.producer.KafkaProducer;
import org.apache.kafka.clients.producer.ProducerConfig;
import org.apache.kafka.clients.producer.ProducerRecord;
import org.apache.kafka.common.serialization.StringSerializer;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.boot.context.event.ApplicationReadyEvent;
import org.springframework.context.event.EventListener;
import org.springframework.stereotype.Component;

import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.Paths;
import java.time.LocalDateTime;
import java.time.format.DateTimeFormatter;
import java.util.*;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicLong;
import java.util.stream.Stream;

/**
 * StockSortMinutesJob - ОДНОКРАТНЫЙ ЗАПУСК для создания отсортированного топика АКЦИЙ
 *
 * ВЕРСИЯ 2.0: Читает с ДИСКА (минуты из JSON-файлов дампов)
 *
 * ЧТО ДЕЛАЕТ:
 * 1. Читает ВСЕ JSON-файлы из папок historical_dumps2024/moex_stocks2024 и historical_dumps/moex_stocks
 * 2. Сливает их в хронологическом порядке через min-heap
 * 3. Сохраняет в топик "quotes_stocks_sorted" с 1 партицией
 *
 * ЗАПУСКАЕТСЯ ОДИН РАЗ:
 * - После завершения закомментировать @Component
 */
@Component
public class StockSortMinutesJob {

    private static final Logger log = LoggerFactory.getLogger(StockSortMinutesJob.class);

    // ================================================
    // ИСТОЧНИКИ ДАННЫХ (диск)
    // ================================================
    private static final String SOURCE_DIR_2024 = "historical_dumps2024/moex_stocks2024";
    private static final String SOURCE_DIR_2025 = "historical_dumps/moex_stocks";

    // ================================================
    // ЦЕЛЕВОЙ ТОПИК KAFKA
    // ================================================
    private static final String TARGET_TOPIC = "quotes_stocks_sorted";
    private static final int TARGET_PARTITIONS = 1;
    private static final short REPLICATION_FACTOR = 1;

    // ================================================
    // ПАРАМЕТРЫ
    // ================================================
    private static final DateTimeFormatter MINUTE_FORMATTER = DateTimeFormatter.ofPattern("yyyy-MM-dd HH:mm");
    private static final int BATCH_SIZE_FOR_FLUSH = 10000;

    @Value("${spring.kafka.bootstrap-servers:localhost:9092}")
    private String bootstrapServers;

    private final ObjectMapper objectMapper = new ObjectMapper()
            .registerModule(new JavaTimeModule())
            .disable(SerializationFeature.WRITE_DATES_AS_TIMESTAMPS);

    private final JsonFactory jsonFactory = new JsonFactory();

    // Статистика
    private final AtomicLong totalMessagesSent = new AtomicLong(0);
    private final AtomicLong totalFilesProcessed = new AtomicLong(0);
    private long startTimeMillis;

    @EventListener(ApplicationReadyEvent.class)
    public void sortAndSaveToKafka() {
        log.info("🔄 ========== STOCK SORT MINUTES JOB v2.0 (ЧТЕНИЕ С ДИСКА, MIN-HEAP) ==========");
        log.info("📁 Source dir 2024: {}", SOURCE_DIR_2024);
        log.info("📁 Source dir 2025: {}", SOURCE_DIR_2025);
        log.info("📤 Target topic: {}", TARGET_TOPIC);
        log.info("⚠️  ЭТОТ ЗАПУСК - ОДНОКРАТНЫЙ! После завершения закомментируйте @Component");
        log.info("");

        startTimeMillis = System.currentTimeMillis();

        try {
            ensureTopicExists();

            log.info("📂 Шаг 1/3: Поиск JSON-файлов...");
            List<Path> allFiles = findAllJsonFiles();
            log.info("   ✅ Найдено {} файлов", allFiles.size());

            if (allFiles.isEmpty()) {
                log.error("❌ Не найдено ни одного JSON-файла!");
                return;
            }

            log.info("📖 Шаг 2/3: Инициализация курсоров...");
            List<FileCursor> cursors = initializeCursors(allFiles);
            log.info("   ✅ Инициализировано {} курсоров", cursors.size());

            if (cursors.isEmpty()) {
                log.error("❌ Не удалось инициализировать ни одного курсора!");
                return;
            }

            log.info("🚀 Шаг 3/3: Min-heap слияние и отправка в Kafka...");
            mergeAndSend(cursors);

            long duration = System.currentTimeMillis() - startTimeMillis;
            log.info("");
            log.info("✅ ========== STOCK SORT MINUTES JOB COMPLETED ==========");
            log.info("   📁 Обработано файлов:      {}", totalFilesProcessed.get());
            log.info("   📤 Отправлено сообщений:   {}", String.format("%,d", totalMessagesSent.get()));
            log.info("   📁 Целевой топик:          {}", TARGET_TOPIC);
            log.info("   ⏱️ Длительность:           {} ms ({} сек)", duration, duration / 1000);
            log.info("");
            log.info("⚠️  ВАЖНО: Теперь закомментируйте @Component в классе StockSortMinutesJob!");

        } catch (Exception e) {
            log.error("❌ Ошибка при сортировке: {}", e.getMessage(), e);
        }
    }

    private List<Path> findAllJsonFiles() throws IOException {
        List<Path> allFiles = new ArrayList<>();
        allFiles.addAll(findJsonFilesInDirectory(SOURCE_DIR_2024));
        allFiles.addAll(findJsonFilesInDirectory(SOURCE_DIR_2025));
        return allFiles;
    }

    private List<Path> findJsonFilesInDirectory(String dirPath) throws IOException {
        Path dir = Paths.get(dirPath);
        if (!Files.exists(dir)) {
            log.warn("   ⚠️ Папка не существует: {}", dirPath);
            return Collections.emptyList();
        }

        try (Stream<Path> paths = Files.list(dir)) {
            return paths.filter(p -> p.toString().endsWith(".json")).toList();
        }
    }

    private List<FileCursor> initializeCursors(List<Path> files) {
        List<FileCursor> cursors = new ArrayList<>();

        for (Path file : files) {
            try {
                FileCursor cursor = new FileCursor();
                cursor.filePath = file;
                cursor.parser = jsonFactory.createParser(file.toFile());
                cursor.parser.setCodec(objectMapper);  // КЛЮЧЕВОЕ ИСПРАВЛЕНИЕ!

                // Извлекаем символ из имени файла (первая часть до "_")
                String fileName = file.getFileName().toString();
                cursor.symbol = fileName.split("_")[0];

                // Парсим файл до начала массива candles
                if (!navigateToCandlesArray(cursor.parser)) {
                    log.debug("   ⚠️ Не найден массив candles в файле: {}", fileName);
                    cursor.parser.close();
                    continue;
                }

                // Читаем первую свечу
                if (!readNextCandle(cursor)) {
                    log.debug("   ⚠️ Файл пуст: {}", fileName);
                    cursor.parser.close();
                    continue;
                }

                cursors.add(cursor);
                log.debug("   📄 Загружен курсор: {} (первая свеча: {})",
                        fileName, cursor.currentCandle.beginTime.format(MINUTE_FORMATTER));

            } catch (Exception e) {
                log.warn("   ⚠️ Ошибка при открытии файла {}: {}", file.getFileName(), e.getMessage());
            }
        }

        return cursors;
    }

    private boolean navigateToCandlesArray(JsonParser parser) throws IOException {
        while (parser.nextToken() != null) {
            if (parser.currentToken() == JsonToken.FIELD_NAME &&
                    "candles".equals(parser.currentName())) {
                parser.nextToken(); // переходим к START_ARRAY
                return parser.currentToken() == JsonToken.START_ARRAY;
            }
        }
        return false;
    }

    private boolean readNextCandle(FileCursor cursor) throws IOException {
        JsonParser parser = cursor.parser;

        while (parser.nextToken() != null) {
            if (parser.currentToken() == JsonToken.START_ARRAY) {
                // Парсим свечу как массив
                List<Object> candleArray = parser.readValueAs(List.class);
                if (candleArray.size() >= 8) {
                    cursor.currentCandle = parseCandleFromArray(candleArray, cursor.symbol);
                    return true;
                }
            } else if (parser.currentToken() == JsonToken.END_ARRAY) {
                return false;
            }
        }

        return false;
    }

    private Candle parseCandleFromArray(List<Object> array, String symbol) {
        Candle candle = new Candle();
        candle.symbol = symbol;
        candle.open = new java.math.BigDecimal(array.get(0).toString());
        candle.close = new java.math.BigDecimal(array.get(1).toString());
        candle.high = new java.math.BigDecimal(array.get(2).toString());
        candle.low = new java.math.BigDecimal(array.get(3).toString());
        candle.value = new java.math.BigDecimal(array.get(4).toString());
        candle.volume = Long.parseLong(array.get(5).toString());

        String beginStr = array.get(6).toString();
        String endStr = array.get(7).toString();
        DateTimeFormatter formatter = DateTimeFormatter.ofPattern("yyyy-MM-dd HH:mm:ss");
        candle.beginTime = LocalDateTime.parse(beginStr, formatter);
        candle.endTime = LocalDateTime.parse(endStr, formatter);

        return candle;
    }

    private void mergeAndSend(List<FileCursor> cursors) {
        PriorityQueue<FileCursor> heap = new PriorityQueue<>(
                Comparator.comparing(c -> c.currentCandle.beginTime)
        );

        for (FileCursor cursor : cursors) {
            if (cursor.currentCandle != null) {
                heap.add(cursor);
            }
        }

        log.info("   📊 Heap инициализирован: {} курсоров", heap.size());

        Properties producerProps = new Properties();
        producerProps.put(ProducerConfig.BOOTSTRAP_SERVERS_CONFIG, bootstrapServers);
        producerProps.put(ProducerConfig.KEY_SERIALIZER_CLASS_CONFIG, StringSerializer.class.getName());
        producerProps.put(ProducerConfig.VALUE_SERIALIZER_CLASS_CONFIG, StringSerializer.class.getName());
        producerProps.put(ProducerConfig.ACKS_CONFIG, "1");
        producerProps.put(ProducerConfig.BATCH_SIZE_CONFIG, 32768);
        producerProps.put(ProducerConfig.LINGER_MS_CONFIG, 10);

        int messagesSinceFlush = 0;
        long lastLogTime = System.currentTimeMillis();
        long lastMessageCount = 0;

        try (KafkaProducer<String, String> producer = new KafkaProducer<>(producerProps)) {

            while (!heap.isEmpty()) {
                FileCursor earliest = heap.poll();
                Candle candle = earliest.currentCandle;

                String candleJson = candleToJson(candle);
                ProducerRecord<String, String> record = new ProducerRecord<>(
                        TARGET_TOPIC,
                        candle.symbol,
                        candleJson
                );
                producer.send(record);

                long sent = totalMessagesSent.incrementAndGet();
                messagesSinceFlush++;

                long now = System.currentTimeMillis();
                if (now - lastLogTime > 5000 && sent - lastMessageCount > 1000) {
                    lastLogTime = now;
                    lastMessageCount = sent;
                    log.info("   📤 Прогресс: отправлено {}, текущая минута: {} {}",
                            String.format("%,d", sent),
                            candle.beginTime.format(MINUTE_FORMATTER),
                            candle.symbol);
                }

                try {
                    if (readNextCandle(earliest)) {
                        heap.add(earliest);
                    } else {
                        earliest.parser.close();
                        long processed = totalFilesProcessed.incrementAndGet();
                        if (processed % 10 == 0) {
                            log.info("   ✅ Файлов завершено: {}/{}", processed, cursors.size());
                        }
                    }
                } catch (IOException e) {
                    log.warn("   ⚠️ Ошибка при чтении следующей свечи из {}: {}",
                            earliest.filePath.getFileName(), e.getMessage());
                    earliest.parser.close();
                }

                if (messagesSinceFlush >= BATCH_SIZE_FOR_FLUSH) {
                    producer.flush();
                    messagesSinceFlush = 0;
                }
            }

            producer.flush();

        } catch (Exception e) {
            log.error("❌ Ошибка при отправке в Kafka: {}", e.getMessage(), e);
        }

        for (FileCursor cursor : cursors) {
            try {
                if (cursor.parser != null) {
                    cursor.parser.close();
                }
            } catch (IOException ignored) {}
        }
    }

    private String candleToJson(Candle candle) {
        try {
            Map<String, Object> message = new LinkedHashMap<>();
            message.put("symbol", candle.symbol);
            message.put("type", "STOCK");
            message.put("open", candle.open);
            message.put("close", candle.close);
            message.put("high", candle.high);
            message.put("low", candle.low);
            message.put("value", candle.value);
            message.put("volume", candle.volume);
            message.put("begin", candle.beginTime.format(DateTimeFormatter.ofPattern("yyyy-MM-dd HH:mm:ss")));
            message.put("end", candle.endTime.format(DateTimeFormatter.ofPattern("yyyy-MM-dd HH:mm:ss")));

            return objectMapper.writeValueAsString(message);
        } catch (Exception e) {
            log.error("Ошибка конвертации свечи в JSON: {}", e.getMessage());
            return "{}";
        }
    }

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
            Thread.sleep(2000);

        } catch (Exception e) {
            log.warn("   ⚠️ Ошибка при создании топика: {}", e.getMessage());
        }
    }

    // ==================== ВНУТРЕННИЕ КЛАССЫ ====================

    private static class FileCursor {
        Path filePath;
        JsonParser parser;
        String symbol;
        Candle currentCandle;
    }

    private static class Candle {
        String symbol;
        java.math.BigDecimal open;
        java.math.BigDecimal close;
        java.math.BigDecimal high;
        java.math.BigDecimal low;
        java.math.BigDecimal value;
        long volume;
        LocalDateTime beginTime;
        LocalDateTime endTime;
    }
}