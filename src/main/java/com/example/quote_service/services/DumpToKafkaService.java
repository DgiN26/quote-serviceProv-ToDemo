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
import java.time.LocalDate;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.stream.Stream;

/**
 * Сервис загрузки минутных свечей акций MOEX из папки historical_dumps/moex_stocks
 * Отправляет каждую свечу отдельным сообщением в Kafka топик "quotes"
 *
 * Формат сообщения:
 * {
 *   "symbol": "SBER",
 *   "type": "STOCK",
 *   "open": 252.6,
 *   "close": 252.6,
 *   "high": 252.6,
 *   "low": 252.6,
 *   "volume": 20,
 *   "begin": "2025-04-15 10:00:00",
 *   "end": "2025-04-15 10:00:59"
 * }
 */
//@Service
public class DumpToKafkaService {

    private static final Logger log = LoggerFactory.getLogger(DumpToKafkaService.class);

    private static final String TOPIC = "quotes";
    private static final String SOURCE_DIR = "historical_dumps/moex_futuresfull";
    private static final long PAUSE_SECONDS = 50;

    @Autowired
    private KafkaTemplate<String, String> kafkaTemplate;

    @Autowired
    private ObjectMapper objectMapper;

    @Value("${dumps.process-on-startup:true}")
    private boolean processOnStartup;

    private final AtomicBoolean dumpsProcessed = new AtomicBoolean(false);
    private final AtomicBoolean realTimeMode = new AtomicBoolean(false);

    private final AtomicInteger totalFiles = new AtomicInteger(0);
    private final AtomicInteger totalCandles = new AtomicInteger(0);
    private final AtomicInteger totalStocks = new AtomicInteger(0);

    public boolean isRealTimeMode() {
        return realTimeMode.get();
    }

    @EventListener(ApplicationReadyEvent.class)
    public void processAllDumps() {
        if (!processOnStartup) {
            log.info("⏭️ Dump processing disabled");
            enableRealTimeMode();
            return;
        }

        if (!dumpsProcessed.compareAndSet(false, true)) {
            log.warn("⚠️ Dumps already processed, skipping");
            return;
        }

        log.info("🚀 ========== STARTING MOEX STOCKS DUMP PROCESSING ==========");
        log.info("📁 Source directory: {}", SOURCE_DIR);
        long startTime = System.currentTimeMillis();

        Path dirPath = Paths.get(SOURCE_DIR);
        if (!Files.exists(dirPath)) {
            log.error("❌ Directory not found: {}", SOURCE_DIR);
            return;
        }

        try (Stream<Path> paths = Files.list(dirPath)) {
            long fileCount = paths.filter(p -> p.toString().endsWith(".json")).count();
            log.info("📄 Found {} JSON files", fileCount);
        } catch (IOException e) {
            log.error("Error scanning directory: {}", e.getMessage());
            return;
        }

        try (Stream<Path> paths = Files.list(dirPath)) {
            paths.filter(p -> p.toString().endsWith(".json"))
                    .forEach(this::processDumpFile);
        } catch (IOException e) {
            log.error("Error reading directory: {}", e.getMessage());
        }

        long duration = System.currentTimeMillis() - startTime;

        log.info("✅ ========== DUMP PROCESSING COMPLETED ==========");
        log.info("   📁 Files processed: {}", totalFiles.get());
        log.info("   🏢 Stocks processed: {}", totalStocks.get());
        log.info("   🕯️ Candles sent: {}", String.format("%,d", totalCandles.get()));
        log.info("   ⏱️ Duration: {} ms", duration);

        // Пауза перед включением реального режима
        log.info("⏳ PAUSE: Waiting {} seconds before enabling real-time mode...", PAUSE_SECONDS);
        try {
            Thread.sleep(PAUSE_SECONDS * 1000);
        } catch (InterruptedException e) {
            log.warn("Pause interrupted: {}", e.getMessage());
            Thread.currentThread().interrupt();
        }

        log.info("🎯 Enabling REAL-TIME MODE");
        enableRealTimeMode();
    }

    /**
     * Обрабатывает один JSON-файл акции
     */
    private void processDumpFile(Path filePath) {
        try {
            JsonNode root = objectMapper.readTree(filePath.toFile());

            String symbol = getSymbol(root, filePath);
            String type = "STOCK";
            String date = getDate(root);

            log.info("📊 Processing: {} [{}] from {}", symbol, type, date);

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
                if (sendCandleToKafka(symbol, type, date, candle)) {
                    sentCount++;
                }

                // Прогресс каждые 10000 свечей
                if (sentCount % 10000 == 0) {
                    log.info("   📈 {}: sent {}/{} candles", symbol, sentCount, candlesCount);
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
     * Формат: {symbol, type, open, close, high, low, volume, begin, end}
     */
    private boolean sendCandleToKafka(String symbol, String type, String date, JsonNode candle) {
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

    private String getSymbol(JsonNode root, Path filePath) {
        if (root.has("symbol") && !root.get("symbol").isNull()) {
            return root.get("symbol").asText();
        }
        String fileName = filePath.getFileName().toString();
        return fileName.split("_")[0];
    }

    private String getDate(JsonNode root) {
        if (root.has("date") && !root.get("date").isNull()) {
            return root.get("date").asText();
        }
        return LocalDate.now().toString();
    }

    private JsonNode getCandlesNode(JsonNode root) {
        if (root.has("candles") && root.get("candles").isArray()) {
            return root.get("candles");
        }
        if (root.has("data") && root.get("data").isArray()) {
            return root.get("data");
        }
        return null;
    }

    private void enableRealTimeMode() {
        realTimeMode.set(true);
        log.info("🔓 REAL-TIME MODE ENABLED");
    }
}