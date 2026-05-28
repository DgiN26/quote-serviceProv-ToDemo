// Файл: StocksDumpToKafkaService.java
// Путь: com.example.quote_service.services.StocksDumpToKafkaService

package com.example.quote_service.services;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.databind.node.ObjectNode;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.boot.context.event.ApplicationReadyEvent;
import org.springframework.context.event.EventListener;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.stereotype.Service;

import java.io.IOException;
import java.math.BigDecimal;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.Paths;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.stream.Stream;

/**
 * Сервис загрузки минутных свечей акций MOEX из папок:
 * - historical_dumps2024/moex_stocks2024
 * - historical_dumps/moex_stocks
 *
 * Отправляет каждую свечу отдельным сообщением в Kafka топик "quotes_stocks"
 *
 * Формат сообщения:
 * {
 *   "symbol": "ETLN",
 *   "type": "STOCK",
 *   "open": 57.64,
 *   "close": 57.64,
 *   "high": 57.64,
 *   "low": 57.64,
 *   "volume": 17,
 *   "begin": "2025-04-15 09:59:00",
 *   "end": "2025-04-15 09:59:59"
 * }
 */
//@Service
public class StocksDumpToKafkaService {

    private static final Logger log = LoggerFactory.getLogger(StocksDumpToKafkaService.class);

    private static final String TOPIC = "quotes_stocks";

    private static final String SOURCE_DIR_2024 = "historical_dumps2024/moex_stocks2024";
    private static final String SOURCE_DIR_2025 = "historical_dumps/moex_stocks";

    @Autowired
    private KafkaTemplate<String, String> kafkaTemplate;

    @Autowired
    private ObjectMapper objectMapper;

    @Value("${stocks.dumps.process-on-startup:true}")
    private boolean processOnStartup;

    private final AtomicBoolean dumpsProcessed = new AtomicBoolean(false);

    private final AtomicInteger totalFiles = new AtomicInteger(0);
    private final AtomicInteger totalCandles = new AtomicInteger(0);
    private final AtomicInteger totalStocks = new AtomicInteger(0);

    @EventListener(ApplicationReadyEvent.class)
    public void processAllDumps() {
        if (!processOnStartup) {
            log.info("⏭️ Stocks dump processing disabled");
            return;
        }

        if (!dumpsProcessed.compareAndSet(false, true)) {
            log.warn("⚠️ Stocks dumps already processed, skipping");
            return;
        }

        log.info("🚀 ========== STARTING MOEX STOCKS DUMP PROCESSING ==========");
        long startTime = System.currentTimeMillis();

        // Обрабатываем первую папку (2024)
        processDirectory(SOURCE_DIR_2024);

        // Обрабатываем вторую папку (2025)
        processDirectory(SOURCE_DIR_2025);

        long duration = System.currentTimeMillis() - startTime;

        log.info("✅ ========== STOCKS DUMP PROCESSING COMPLETED ==========");
        log.info("   📁 Files processed: {}", totalFiles.get());
        log.info("   🏢 Stocks processed: {}", totalStocks.get());
        log.info("   🕯️ Candles sent: {}", String.format("%,d", totalCandles.get()));
        log.info("   ⏱️ Duration: {} ms", duration);

        log.info("🔒 Service finished. No real-time mode.");
    }

    /**
     * Обрабатывает все JSON-файлы в указанной директории
     */
    private void processDirectory(String dirPath) {
        Path dir = Paths.get(dirPath);

        if (!Files.exists(dir)) {
            log.warn("📁 Directory not found: {}", dirPath);
            return;
        }

        try (Stream<Path> paths = Files.list(dir)) {
            long fileCount = paths.filter(p -> p.toString().endsWith(".json")).count();
            log.info("📄 Found {} JSON files in {}", fileCount, dirPath);
        } catch (IOException e) {
            log.error("Error scanning directory {}: {}", dirPath, e.getMessage());
            return;
        }

        try (Stream<Path> paths = Files.list(dir)) {
            paths.filter(p -> p.toString().endsWith(".json"))
                    .forEach(this::processDumpFile);
        } catch (IOException e) {
            log.error("Error reading directory {}: {}", dirPath, e.getMessage());
        }
    }

    /**
     * Обрабатывает один JSON-файл акции
     */
    private void processDumpFile(Path filePath) {
        try {
            JsonNode root = objectMapper.readTree(filePath.toFile());

            String symbol = getSymbol(root, filePath);
            String type = "STOCK";

            log.info("📊 Processing: {} [{}] from {}", symbol, type, filePath.getFileName());

            JsonNode candlesNode = getCandlesNode(root);
            if (candlesNode == null || !candlesNode.isArray() || candlesNode.size() == 0) {
                log.warn("   ⚠️ No candles found for {}", symbol);
                return;
            }

            int candlesCount = candlesNode.size();
            totalStocks.incrementAndGet();
            totalFiles.incrementAndGet();

            int sentCount = 0;
            for (JsonNode candle : candlesNode) {
                if (sendCandleToKafka(symbol, type, candle)) {
                    sentCount++;
                }
            }

            totalCandles.addAndGet(sentCount);
            log.info("   ✅ {}: {}/{} candles sent", symbol, sentCount, candlesCount);

        } catch (Exception e) {
            log.error("   ❌ Error processing {}: {}", filePath.getFileName(), e.getMessage());
        }
    }

    /**
     * Отправляет одну минутную свечу в Kafka отдельным сообщением
     */
    private boolean sendCandleToKafka(String symbol, String type, JsonNode candle) {
        try {
            // Индексы массива свечи:
            // 0 - open, 1 - close, 2 - high, 3 - low, 4 - value, 5 - volume, 6 - begin, 7 - end
            BigDecimal open = new BigDecimal(candle.get(0).asText());
            BigDecimal close = new BigDecimal(candle.get(1).asText());
            BigDecimal high = new BigDecimal(candle.get(2).asText());
            BigDecimal low = new BigDecimal(candle.get(3).asText());
            long volume = candle.get(5).asLong();
            String begin = candle.get(6).asText();
            String end = candle.get(7).asText();

            ObjectNode message = objectMapper.createObjectNode();
            message.put("symbol", symbol);
            message.put("type", type);
            message.put("open", open);
            message.put("close", close);
            message.put("high", high);
            message.put("low", low);
            message.put("volume", volume);
            message.put("begin", begin);
            message.put("end", end);

            String messageJson = objectMapper.writeValueAsString(message);

            kafkaTemplate.send(TOPIC, symbol, messageJson)
                    .whenComplete((result, ex) -> {
                        if (ex != null) {
                            log.debug("Failed to send candle for {}: {}", symbol, ex.getMessage());
                        }
                    });

            return true;

        } catch (Exception e) {
            log.debug("Error building message for {}: {}", symbol, e.getMessage());
            return false;
        }
    }

    /**
     * Извлекает символ из JSON или из имени файла
     */
    private String getSymbol(JsonNode root, Path filePath) {
        if (root.has("symbol") && !root.get("symbol").isNull()) {
            return root.get("symbol").asText();
        }
        String fileName = filePath.getFileName().toString();
        return fileName.split("_")[0];
    }

    /**
     * Извлекает узел со свечами из JSON
     */
    private JsonNode getCandlesNode(JsonNode root) {
        if (root.has("candles") && root.get("candles").isArray()) {
            return root.get("candles");
        }
        if (root.has("data") && root.get("data").isArray()) {
            return root.get("data");
        }
        return null;
    }
}