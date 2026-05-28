// Файл: BinanceDataCollector.java
// Путь: com.example.quote_service.services.BinanceDataCollector

package com.example.quote_service.services;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.databind.SerializationFeature;
import com.fasterxml.jackson.databind.node.ArrayNode;
import com.fasterxml.jackson.databind.node.ObjectNode;
import com.fasterxml.jackson.datatype.jsr310.JavaTimeModule;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.http.ResponseEntity;
import org.springframework.http.client.SimpleClientHttpRequestFactory;
import org.springframework.stereotype.Service;
import org.springframework.web.client.RestTemplate;

import jakarta.annotation.PostConstruct;
import jakarta.annotation.PreDestroy;
import java.io.File;
import java.io.IOException;
import java.math.BigDecimal;
import java.nio.file.Files;
import java.nio.file.Paths;
import java.time.Instant;
import java.time.LocalDate;
import java.time.LocalDateTime;
import java.time.ZoneId;
import java.time.format.DateTimeFormatter;
import java.util.*;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.Executors;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;

/**
 * BinanceDataCollector - Сборщик исторических свечей с Binance
 *
 * ЧТО ДЕЛАЕТ:
 * - Загружает дневные свечи (OHLCV) для топ-120 самых прибыльных торговых пар
 * - Период: 14 апреля 2025 - 15 апреля 2026
 * - Сохраняет в папку historical_dumps/binance_spot
 *
 * ОСОБЕННОСТИ:
 * - Использует публичный Binance API (без авторизации)
 * - Лимит 1000 свечей за запрос → 1 запрос на весь период
 * - Сохраняет прогресс и может возобновить при перезапуске
 *
 * ТОП-120 КРИПТОВАЛЮТ (по объёму торгов за последние 24 часа):
 * - BTC, ETH, USDT, BNB, SOL, XRP, DOGE, ADA, AVAX, TRX, SHIB, DOT, LINK, BCH, LTC, NEAR, MATIC, ICP, ETC, HBAR, FIL, APT, ATOM, XLM, KAS, ARB, VET, IMX, OP, MKR, RNDR, AAVE, GRT, ALGO, THETA, RUNE, EGLD, GALA, BSV, FTM, SNX, SAND, EOS, FLOW, QNT, MANA, AXS, NEO, CRO, KAVA, GNO, COMP, KSM, ZEC, DYDX, CHZ, ENS, FXS, AA ve, INJ, LDO, CRV, 1INCH, ENJ, WAXP, ZRX, OMG, BAT, KNC, YFI, SUSHI, UMA, BAND, REN, STORJ, LRC, CELR, SKL, COTI, ALICE, JOE, CAKE, XTZ, ONT, ICX, QTUM, STEEM, HIVE, SYS, SXP, ARK, NULS, ELA, VET, WAN, DGB, SC, XVG, BTT, WIN, HOT, CHR, DENT, FET, AGIX, OCEAN, ROSE, CKB, RVN, ERG, XMR, DASH, ZIL, WAVES, NANO, IOST, CELO, MINA, TON, FLR, SGB
 */
//@Service
public class BinanceDataCollector {

    private static final Logger log = LoggerFactory.getLogger(BinanceDataCollector.class);

    // ================================================
    // КОНФИГУРАЦИЯ
    // ================================================

    // Период сбора данных: 14 апреля 2024 – 15 апреля 2026
    private static final LocalDateTime START_DATE = LocalDateTime.of(2024, 4, 14, 0, 0);
    private static final LocalDateTime END_DATE = LocalDateTime.of(2026, 4, 15, 0, 0);

    // Настройки API
    private static final int DELAY_BETWEEN_REQUESTS_MS = 500;      // 500 мс между запросами
    private static final int DELAY_BETWEEN_SYMBOLS_MS = 1000;      // 1 секунда между символами
    private static final int BINANCE_TIMEOUT_MS = 30000;           // 30 секунд таймаут
    private static final int MAX_RETRIES = 3;                      // Максимум повторов при ошибке
    private static final int MAX_LIMIT = 1000;                     // Binance лимит свечей за запрос

    // Папки для хранения
    private static final String BASE_DIR = "historical_dumps";
    private static final String BINANCE_SPOT_DIR = BASE_DIR + "/binance_spotfull";

    // Прогресс
    private static final String PROGRESS_FILE = BASE_DIR + "/binance_progress.json";

    // ================================================
    // ТОП-120 КРИПТОВАЛЮТ (USDT пары)
    // ================================================
    private final String[] topCryptos = {
            // Tier 1 (капитализация > $10B)
            "BTCUSDT", "ETHUSDT", "BNBUSDT", "SOLUSDT", "XRPUSDT", "DOGEUSDT", "ADAUSDT",
            "AVAXUSDT", "TRXUSDT", "SHIBUSDT", "DOTUSDT", "LINKUSDT", "BCHUSDT", "LTCUSDT",
            "NEARUSDT", "MATICUSDT", "ICPUSDT", "ETCUSDT", "HBARUSDT", "FILUSDT", "APTUSDT",
            "ATOMUSDT", "XLMUSDT", "KASUSDT", "ARBUSDT", "VETUSDT", "IMXUSDT", "OPUSDT",
            "MKRUSDT", "RNDRUSDT", "AAVEUSDT", "GRTUSDT", "ALGOUSDT", "THETAUSDT", "RUNEU SDT",

            // Tier 2 (капитализация $1B – $10B)
            "EGLDUSDT", "GALAUSDT", "BSVUSDT", "FTMUSDT", "SNXUSDT", "SANDUSDT", "EOSUSDT",
            "FLOWUSDT", "QNTUSDT", "MANAUSDT", "AXSUSDT", "NEOUSDT", "CROUSDT", "KAVAUSDT",
            "GNOUSDT", "COMPUSDT", "KSMUSDT", "ZECUSDT", "DYDXUSDT", "CHZUSDT", "ENSUSDT",
            "FXSUSDT", "AAVEUSDT", "INJUSDT", "LDOUSDT", "CRVUSDT", "1INCHUSDT", "ENJUSDT",
            "WAXPUSDT", "ZRXUSDT", "OMGUSDT", "BATUSDT", "KNCUSDT", "YFIUSDT", "SUSHIUSDT",
            "UMAUSDT", "BANDUSDT", "RENUSDT", "STORJUSDT", "LRCUSDT", "CELRUSDT", "SKLUSDT",

            // Tier 3 (капитализация < $1B, но высокая активность)
            "COTIUSDT", "ALICEUSDT", "JOEUSDT", "CAKEUSDT", "XTZUSDT", "ONTUSDT", "ICXUSDT",
            "QTUMUSDT", "STEEMUSDT", "HIVEUSDT", "SYSUSDT", "SXPUSDT", "ARKUSDT", "NULSUSDT",        "ELATUSDT", "VETUSDT", "WANUSDT", "DGBUSDT", "SCUSDT", "XVGUSDT", "BTTUSDT",
            "WINUSDT", "HOTUSDT", "CHRUSDT", "DENTUSDT", "FETUSDT", "AGIXUSDT", "OCEANUSDT",
            "ROSEUSDT", "CKBUSDT", "RVNUSDT", "ERGUSDT", "XMRUSDT", "DASHUSDT", "ZILUSDT",
            "WAVESUSDT", "NANOUSDT", "IOSTUSDT", "CELOUSDT", "MINAUSDT", "TONUSDT", "FLRUSDT", "SGBUSDT"
    };

    // ================================================
    // ПОЛЯ КЛАССА
    // ================================================

    private RestTemplate restTemplate;
    private final ObjectMapper objectMapper = new ObjectMapper()
            .registerModule(new JavaTimeModule())
            .disable(SerializationFeature.WRITE_DATES_AS_TIMESTAMPS);

    private final Map<String, Progress> progressMap = new ConcurrentHashMap<>();
    private final AtomicBoolean isRunning = new AtomicBoolean(true);
    private final AtomicInteger totalSymbolsProcessed = new AtomicInteger(0);
    private final AtomicInteger totalCandlesCollected = new AtomicInteger(0);
    private final AtomicInteger totalRequests = new AtomicInteger(0);
    private final AtomicInteger failedRequests = new AtomicInteger(0);

    private ScheduledExecutorService progressSaver;

    @Value("${binance.collector.enabled:true}")
    private boolean collectorEnabled;

    @PostConstruct
    public void init() {
        if (!collectorEnabled) {
            log.info("⏭️ BinanceDataCollector disabled");
            return;
        }

        SimpleClientHttpRequestFactory factory = new SimpleClientHttpRequestFactory();
        factory.setConnectTimeout(BINANCE_TIMEOUT_MS);
        factory.setReadTimeout(BINANCE_TIMEOUT_MS);
        restTemplate = new RestTemplate(factory);

        log.info("🚀 ========== BINANCE DATA COLLECTOR STARTED ==========");
        log.info("📅 Period: {} to {}",
                START_DATE.format(DateTimeFormatter.ISO_LOCAL_DATE),
                END_DATE.format(DateTimeFormatter.ISO_LOCAL_DATE));
        log.info("📊 Instruments: {} top cryptocurrency pairs", topCryptos.length);
        log.info("⏱️ Delay: {}ms between requests, {}ms between symbols",
                DELAY_BETWEEN_REQUESTS_MS, DELAY_BETWEEN_SYMBOLS_MS);
        log.info("📦 Each request returns up to {} candles", MAX_LIMIT);

        createDirectories();
        loadProgress();
        startProgressSaver();

        new Thread(this::collectAllHistoricalData).start();
    }

    private void createDirectories() {
        try {
            Files.createDirectories(Paths.get(BASE_DIR));
            Files.createDirectories(Paths.get(BINANCE_SPOT_DIR));
            log.info("📁 Directories created: {}", BASE_DIR);
        } catch (IOException e) {
            log.error("Failed to create directories: {}", e.getMessage());
        }
    }

    private void loadProgress() {
        File progressFile = new File(PROGRESS_FILE);
        if (progressFile.exists()) {
            try {
                Progress[] progresses = objectMapper.readValue(progressFile, Progress[].class);
                for (Progress p : progresses) {
                    progressMap.put(p.getSymbol(), p);
                }
                log.info("✅ Loaded progress for {} symbols", progressMap.size());
            } catch (IOException e) {
                log.warn("Could not load progress file, starting fresh: {}", e.getMessage());
            }
        }
    }

    private void saveProgress() {
        try {
            File tempFile = new File(PROGRESS_FILE + ".tmp");
            objectMapper.writerWithDefaultPrettyPrinter().writeValue(tempFile, progressMap.values());
            File destFile = new File(PROGRESS_FILE);
            if (destFile.exists()) {
                destFile.delete();
            }
            tempFile.renameTo(destFile);
            log.debug("💾 Progress saved ({} symbols)", progressMap.size());
        } catch (IOException e) {
            log.error("Failed to save progress: {}", e.getMessage());
        }
    }

    private void startProgressSaver() {
        progressSaver = Executors.newSingleThreadScheduledExecutor();
        progressSaver.scheduleAtFixedRate(this::saveProgress, 30, 30, TimeUnit.SECONDS);
    }

    private void collectAllHistoricalData() {
        long startTime = System.currentTimeMillis();

        log.info("📥 STEP 1/1: Collecting Binance spot data ({} symbols)", topCryptos.length);
        collectSymbols(topCryptos, BINANCE_SPOT_DIR);

        long duration = System.currentTimeMillis() - startTime;
        log.info("✅ ========== BINANCE COLLECTION COMPLETED ==========");
        log.info("   📊 Symbols processed: {}", totalSymbolsProcessed.get());
        log.info("   🕯️ Total candles collected: {}", String.format("%,d", totalCandlesCollected.get()));
        log.info("   📡 Total API requests: {}", String.format("%,d", totalRequests.get()));
        log.info("   ❌ Failed requests: {}", failedRequests.get());
        log.info("   ⏱️ Duration: {} minutes", duration / 60000);

        saveProgress();
    }

    private void collectSymbols(String[] symbols, String dir) {
        for (int i = 0; i < symbols.length; i++) {
            if (!isRunning.get()) {
                log.warn("⏸️ Collection interrupted");
                return;
            }

            String symbol = symbols[i];
            try {
                collectSingleSymbol(symbol, dir);
                totalSymbolsProcessed.incrementAndGet();
            } catch (Exception e) {
                log.error("❌ Failed to collect {}: {}", symbol, e.getMessage());
            }

            if (i < symbols.length - 1) {
                try {
                    Thread.sleep(DELAY_BETWEEN_SYMBOLS_MS);
                } catch (InterruptedException e) {
                    Thread.currentThread().interrupt();
                    break;
                }
            }
        }
    }

    /**
     * Сбор данных для одного символа
     */
    private void collectSingleSymbol(String symbol, String dir) {
        Progress progress = progressMap.getOrDefault(symbol, new Progress(symbol, START_DATE));

        // Если уже закончили или текущая дата после END_DATE - пропускаем
        LocalDateTime currentDay = progress.getLastSavedTime();
        if (currentDay.isAfter(END_DATE) || currentDay.isEqual(END_DATE)) {
            log.info("✅ {}: already completed (last day: {})", symbol, currentDay);
            return;
        }

        log.info("📥 {}: starting from {}", symbol, currentDay);

        // Конвертируем даты в timestamp (Unix milliseconds)
        long startTimestamp = currentDay.atZone(ZoneId.systemDefault()).toInstant().toEpochMilli();
        long endTimestamp = END_DATE.atZone(ZoneId.systemDefault()).toInstant().toEpochMilli();

        // Binance лимит 1000 свечей за запрос
        // Для периода ~365 дней достаточно одного запроса + повторный запрос если нужно больше
        long oneDayMs = 24 * 60 * 60 * 1000L;
        long daysNeeded = (endTimestamp - startTimestamp) / oneDayMs;

        if (daysNeeded > MAX_LIMIT) {
            log.warn("   ⚠️ {}: {} days requested (limit {}), will fetch in batches",
                    symbol, daysNeeded, MAX_LIMIT);
        }

        List<BinanceCandle> allCandles = new ArrayList<>();

        // Запрашиваем свечи с Binance
        List<BinanceCandle> candles = fetchWithRetry(symbol, startTimestamp, endTimestamp);

        if (candles != null && !candles.isEmpty()) {
            allCandles.addAll(candles);
            log.debug("   {}: got {} candles", symbol, candles.size());

            // Обновляем прогресс (последняя дата из полученных свечей)
            if (!candles.isEmpty()) {
                BinanceCandle lastCandle = candles.get(candles.size() - 1);
                LocalDateTime lastDate = LocalDateTime.ofInstant(
                        Instant.ofEpochMilli(lastCandle.openTime),
                        ZoneId.systemDefault());
                progress.setLastSavedTime(lastDate);
            }
        }

        if (!allCandles.isEmpty()) {
            // Сохраняем все свечи в файл
            saveCandlesToFile(symbol, dir, allCandles);

            progress.setTotalCandles(allCandles.size());
            progress.setRequestCount(1);
            progress.setLastUpdate(LocalDateTime.now());
            progressMap.put(symbol, progress);

            totalCandlesCollected.addAndGet(allCandles.size());
            totalRequests.addAndGet(1);

            log.info("   ✅ {}: saved {} candles, from {} to {}",
                    symbol, allCandles.size(),
                    START_DATE.toLocalDate(), END_DATE.toLocalDate());
        } else {
            log.warn("   ⚠️ {}: NO DATA collected", symbol);
        }
    }

    /**
     * Запрос свечей с Binance API с повторами при ошибке
     */
    private List<BinanceCandle> fetchWithRetry(String symbol, long startTime, long endTime) {
        for (int attempt = 1; attempt <= MAX_RETRIES; attempt++) {
            try {
                return fetchBinanceCandles(symbol, startTime, endTime);
            } catch (Exception e) {
                log.warn("   {}: attempt {}/{} failed: {}",
                        symbol, attempt, MAX_RETRIES, e.getMessage());
                if (attempt < MAX_RETRIES) {
                    try {
                        Thread.sleep(2000 * attempt);
                    } catch (InterruptedException ie) {
                        Thread.currentThread().interrupt();
                        break;
                    }
                }
            }
        }
        failedRequests.incrementAndGet();
        return Collections.emptyList();
    }

    /**
     * Запрос свечей к Binance API
     * Endpoint: GET /api/v3/klines
     */
    private List<BinanceCandle> fetchBinanceCandles(String symbol, long startTime, long endTime) {
        List<BinanceCandle> candles = new ArrayList<>();

        long durationMs = endTime - startTime;
        long days = durationMs / (24 * 60 * 60 * 1000L);

        if (days > MAX_LIMIT) {
            return fetchBinanceCandlesBatched(symbol, startTime, endTime);
        }

        String url = String.format(
                "https://api.binance.com/api/v3/klines?symbol=%s&interval=1d&startTime=%d&endTime=%d&limit=%d",
                symbol, startTime, endTime, MAX_LIMIT);

        try {
            ResponseEntity<String> response = restTemplate.getForEntity(url, String.class);

            if (response.getStatusCode().is2xxSuccessful() && response.getBody() != null) {
                // ← ИСПРАВЛЕНО: обертка в try-catch
                try {
                    JsonNode root = objectMapper.readTree(response.getBody());

                    if (root.isArray()) {
                        for (JsonNode candleNode : root) {
                            if (candleNode.size() >= 6) {
                                BinanceCandle candle = new BinanceCandle();
                                candle.openTime = candleNode.get(0).asLong();
                                candle.open = new BigDecimal(candleNode.get(1).asText());
                                candle.high = new BigDecimal(candleNode.get(2).asText());
                                candle.low = new BigDecimal(candleNode.get(3).asText());
                                candle.close = new BigDecimal(candleNode.get(4).asText());
                                candle.volume = new BigDecimal(candleNode.get(5).asText());
                                candle.closeTime = candleNode.get(6).asLong();

                                candles.add(candle);
                            }
                        }
                    }
                } catch (Exception e) {
                    log.error("Error parsing JSON for {}: {}", symbol, e.getMessage());
                    return Collections.emptyList();
                }
            }
        } catch (Exception e) {
            log.error("Error fetching candles for {}: {}", symbol, e.getMessage());
            return Collections.emptyList();
        }

        try {
            Thread.sleep(DELAY_BETWEEN_REQUESTS_MS);
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
        }

        return candles;
    }

    /**
     * Пакетный запрос свечей (если нужно больше MAX_LIMIT)
     */
    private List<BinanceCandle> fetchBinanceCandlesBatched(String symbol, long startTime, long endTime) {
        List<BinanceCandle> allCandles = new ArrayList<>();
        long currentStart = startTime;
        long oneDayMs = 24 * 60 * 60 * 1000L;
        long batchSizeDays = MAX_LIMIT;
        long batchSizeMs = batchSizeDays * oneDayMs;

        int batchCount = 0;

        while (currentStart < endTime && isRunning.get()) {
            long currentEnd = Math.min(currentStart + batchSizeMs, endTime);

            String url = String.format(
                    "https://api.binance.com/api/v3/klines?symbol=%s&interval=1d&startTime=%d&endTime=%d&limit=%d",
                    symbol, currentStart, currentEnd, MAX_LIMIT);

            try {
                ResponseEntity<String> response = restTemplate.getForEntity(url, String.class);

                if (response.getStatusCode().is2xxSuccessful() && response.getBody() != null) {
                    JsonNode root = objectMapper.readTree(response.getBody());

                    if (root.isArray()) {
                        for (JsonNode candleNode : root) {
                            if (candleNode.size() >= 6) {
                                BinanceCandle candle = new BinanceCandle();
                                candle.openTime = candleNode.get(0).asLong();
                                candle.open = new BigDecimal(candleNode.get(1).asText());
                                candle.high = new BigDecimal(candleNode.get(2).asText());
                                candle.low = new BigDecimal(candleNode.get(3).asText());
                                candle.close = new BigDecimal(candleNode.get(4).asText());
                                candle.volume = new BigDecimal(candleNode.get(5).asText());
                                candle.closeTime = candleNode.get(6).asLong();

                                allCandles.add(candle);
                            }
                        }
                    }
                }

                batchCount++;
                if (batchCount % 10 == 0) {
                    log.info("   {}: batch {} completed, {} candles so far",
                            symbol, batchCount, allCandles.size());
                }

                // Задержка между батчами
                Thread.sleep(DELAY_BETWEEN_REQUESTS_MS);

            } catch (Exception e) {
                log.warn("   {}: batch {} failed: {}", symbol, batchCount, e.getMessage());
                // Пробуем продолжить со следующего батча
            }

            currentStart = currentEnd;
        }

        totalRequests.addAndGet(batchCount);
        return allCandles;
    }

    /**
     * Сохраняет свечи в JSON-файл
     */
    private void saveCandlesToFile(String symbol, String dir, List<BinanceCandle> candles) {
        try {
            String filename = String.format("%s/%s_%s.json", dir, symbol, LocalDate.now());
            File file = new File(filename);

            // Сортируем по времени
            candles.sort(Comparator.comparingLong(c -> c.openTime));

            // Находим min/max даты
            long minTime = candles.get(0).openTime;
            long maxTime = candles.get(candles.size() - 1).closeTime;
            LocalDateTime minDateTime = LocalDateTime.ofInstant(Instant.ofEpochMilli(minTime), ZoneId.systemDefault());
            LocalDateTime maxDateTime = LocalDateTime.ofInstant(Instant.ofEpochMilli(maxTime), ZoneId.systemDefault());

            // Создаём JSON
            ObjectNode root = objectMapper.createObjectNode();
            root.put("symbol", symbol.replace("USDT", ""));
            root.put("type", "CRYPTO");
            root.put("exchange", "BINANCE");
            root.put("date", LocalDate.now().toString());
            root.put("from_date", minDateTime.format(DateTimeFormatter.ISO_LOCAL_DATE));
            root.put("till_date", maxDateTime.format(DateTimeFormatter.ISO_LOCAL_DATE));
            root.put("candles_count", candles.size());

            ArrayNode candlesArray = objectMapper.createArrayNode();
            for (BinanceCandle c : candles) {
                ArrayNode candle = objectMapper.createArrayNode();
                candle.add(c.open);
                candle.add(c.close);
                candle.add(c.high);
                candle.add(c.low);
                candle.add(0);  // value (не используется)
                candle.add(c.volume);

                String beginTime = LocalDateTime.ofInstant(Instant.ofEpochMilli(c.openTime), ZoneId.systemDefault())
                        .format(DateTimeFormatter.ofPattern("yyyy-MM-dd HH:mm:ss"));
                String endTime = LocalDateTime.ofInstant(Instant.ofEpochMilli(c.closeTime), ZoneId.systemDefault())
                        .format(DateTimeFormatter.ofPattern("yyyy-MM-dd HH:mm:ss"));
                candle.add(beginTime);
                candle.add(endTime);

                candlesArray.add(candle);
            }
            root.set("candles", candlesArray);

            ArrayNode columns = objectMapper.createArrayNode();
            columns.add("open");
            columns.add("close");
            columns.add("high");
            columns.add("low");
            columns.add("value");
            columns.add("volume");
            columns.add("begin");
            columns.add("end");
            root.set("columns", columns);

            // Атомарная запись
            File tempFile = new File(filename + ".tmp");
            objectMapper.writerWithDefaultPrettyPrinter().writeValue(tempFile, root);

            if (file.exists()) {
                file.delete();
            }
            tempFile.renameTo(file);

            log.info("   💾 {}: saved to {}", symbol, filename);

        } catch (Exception e) {
            log.error("Failed to save candles for {}: {}", symbol, e.getMessage());
        }
    }

    @PreDestroy
    public void shutdown() {
        log.info("🛑 Shutting down BinanceDataCollector...");
        log.info("   📊 Total symbols processed: {}", totalSymbolsProcessed.get());
        log.info("   🕯️ Total candles collected: {}", String.format("%,d", totalCandlesCollected.get()));
        log.info("   📡 Total API requests: {}", String.format("%,d", totalRequests.get()));
        log.info("   ❌ Failed requests: {}", failedRequests.get());
        isRunning.set(false);
        saveProgress();
        if (progressSaver != null) {
            progressSaver.shutdown();
            try {
                progressSaver.awaitTermination(5, TimeUnit.SECONDS);
            } catch (InterruptedException e) {
                progressSaver.shutdownNow();
            }
        }
    }

    // ==================== ВНУТРЕННИЕ КЛАССЫ ====================

    private static class BinanceCandle {
        long openTime;
        BigDecimal open;
        BigDecimal high;
        BigDecimal low;
        BigDecimal close;
        BigDecimal volume;
        long closeTime;
    }

    private static class Progress {
        private String symbol;
        private LocalDateTime startDate;
        private LocalDateTime lastSavedTime;
        private int totalCandles;
        private int requestCount;
        private LocalDateTime lastUpdate;

        public Progress() {}

        public Progress(String symbol, LocalDateTime startDate) {
            this.symbol = symbol;
            this.startDate = startDate;
            this.lastSavedTime = startDate;
            this.totalCandles = 0;
            this.requestCount = 0;
            this.lastUpdate = LocalDateTime.now();
        }

        public String getSymbol() { return symbol; }
        public void setSymbol(String symbol) { this.symbol = symbol; }
        public LocalDateTime getStartDate() { return startDate; }
        public void setStartDate(LocalDateTime startDate) { this.startDate = startDate; }
        public LocalDateTime getLastSavedTime() { return lastSavedTime; }
        public void setLastSavedTime(LocalDateTime lastSavedTime) { this.lastSavedTime = lastSavedTime; }
        public int getTotalCandles() { return totalCandles; }
        public void setTotalCandles(int totalCandles) { this.totalCandles = totalCandles; }
        public int getRequestCount() { return requestCount; }
        public void setRequestCount(int requestCount) { this.requestCount = requestCount; }
        public LocalDateTime getLastUpdate() { return lastUpdate; }
        public void setLastUpdate(LocalDateTime lastUpdate) { this.lastUpdate = lastUpdate; }
    }
}