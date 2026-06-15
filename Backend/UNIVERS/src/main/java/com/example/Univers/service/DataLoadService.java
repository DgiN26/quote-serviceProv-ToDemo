package com.example.Univers.service;

import com.example.Univers.logging.Logger;
import com.example.Univers.model.Signal;
import com.example.Univers.simulation.MEUniversal;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.scheduling.annotation.Async;
import org.springframework.stereotype.Service;

import java.math.BigDecimal;
import java.sql.*;
import java.time.LocalDateTime;
import java.util.*;
import java.util.concurrent.CompletableFuture;

@Service
public class DataLoadService {

    private final Logger log = Logger.getLogger(DataLoadService.class);

    @Autowired(required = false)
    private CacheService cacheService;

    @Value("${redis.cache.enabled:true}")
    private boolean cacheEnabled;

    @Value("${redis.cache.ttl.daily-data:86400}")
    private long dailyDataTtl;  // TTL для дневных данных (24 часа)

    @Value("${redis.cache.ttl.symbols:86400}")
    private long symbolsTtl;     // TTL для списка символов (24 часа)

    /**
     * Асинхронная загрузка минутных данных
     */
    @Async
    public CompletableFuture<Map<String, List<MEUniversal.MinuteCandle>>> loadMinuteCandlesAsync(
            Connection conn, Map<String, List<Signal>> signals,
            String fromDate, String toDate) throws SQLException {

        return CompletableFuture.completedFuture(
                loadMinuteCandlesForSignals(conn, signals, fromDate, toDate)
        );
    }

    /**
     * Загружает минутные данные только для дней с сигналами (БЕЗ кеширования)
     */
    /**
     * Оптимизированная версия с пакетной загрузкой по 100 дат за раз
     */
    /**
     * Оптимизированная загрузка минутных данных
     * - Возвращает MinuteCandle с double price и long timestamp
     * - Загружает только торговые часы
     */
    public Map<String, List<MEUniversal.MinuteCandle>> loadMinuteCandlesForSignals(
            Connection conn, Map<String, List<Signal>> signals,
            String fromDate, String toDate) throws SQLException {

        Map<String, List<MEUniversal.MinuteCandle>> minuteData = new LinkedHashMap<>();

        if (signals == null || signals.isEmpty()) {
            return minuteData;
        }

            // Собираем даты с сигналами
        Map<String, Set<String>> symbolDates = new HashMap<>();
        for (Map.Entry<String, List<Signal>> entry : signals.entrySet()) {
            Set<String> dates = new HashSet<>();
            for (Signal s : entry.getValue()) {
                dates.add(s.getDate());
            }
            symbolDates.put(entry.getKey(), dates);
        }

        // Параметры торговой сессии
        int tradeStartHour = 10;
        int tradeEndHour = 18;

        for (Map.Entry<String, Set<String>> entry : symbolDates.entrySet()) {
            String symbol = entry.getKey();
            List<String> dates = new ArrayList<>(entry.getValue());

            if (dates.isEmpty()) continue;

            String placeholders = String.join(",", Collections.nCopies(dates.size(), "?"));
            String sql = String.format("""
            SELECT symbol, begin_time, close
            FROM minute_candles
            WHERE symbol = ?
              AND toDate(begin_time) IN (%s)
              AND toHour(begin_time) BETWEEN ? AND ?
            ORDER BY begin_time
            """, placeholders);

            try (PreparedStatement stmt = conn.prepareStatement(sql)) {
                stmt.setFetchSize(10000);

                int idx = 1;
                stmt.setString(idx++, symbol);
                for (String date : dates) {
                    stmt.setString(idx++, date);
                }
                stmt.setInt(idx++, tradeStartHour);
                stmt.setInt(idx, tradeEndHour);

                List<MEUniversal.MinuteCandle> candles = new ArrayList<>();
                try (ResultSet rs = stmt.executeQuery()) {
                    while (rs.next()) {
                        long timestamp = rs.getTimestamp("begin_time").getTime();
                        double close = rs.getDouble("close");
                        candles.add(new MEUniversal.MinuteCandle(symbol, close, timestamp));
                    }
                }

                if (!candles.isEmpty()) {
                    minuteData.put(symbol, candles);
                }
            }
        }

        return minuteData;
    }

    /**
     * Загружает дневные свечи из таблицы daily_candles (с кешированием)
     */
    public Map<String, DailyHistory> loadDailyCandles(Connection conn, List<String> symbols,
                                                      String dateFrom, String dateTo) throws SQLException {

        String cacheKey = buildDailyDataCacheKey(symbols, dateFrom, dateTo);

        if (cacheEnabled && cacheService != null) {
            Map<String, DailyHistory> cached = cacheService.get(cacheKey, Map.class);
            if (cached != null) {
                log.info("📦 Cache HIT for daily data: {}", cacheKey);
                return cached;
            }
        }

        Map<String, DailyHistory> allData = new LinkedHashMap<>();

        String placeholders = String.join(",", Collections.nCopies(symbols.size(), "?"));
        String sql = String.format("""
            SELECT symbol, date, open, high, low, close, volume
            FROM daily_candles
            WHERE symbol IN (%s)
              AND date >= ? AND date <= ?
            ORDER BY symbol, date
            """, placeholders);

        try (PreparedStatement stmt = conn.prepareStatement(sql)) {
            int idx = 1;
            for (String symbol : symbols) {
                stmt.setString(idx++, symbol);
            }
            stmt.setString(idx++, dateFrom);
            stmt.setString(idx, dateTo);

            ResultSet rs = stmt.executeQuery();

            while (rs.next()) {
                String symbol = rs.getString("symbol");
                String date = rs.getString("date");
                double high = rs.getDouble("high");
                double low = rs.getDouble("low");
                double close = rs.getDouble("close");
                double open = rs.getDouble("open");
                long volume = rs.getLong("volume");

                DailyHistory history = allData.computeIfAbsent(symbol, k -> new DailyHistory());
                history.add(date, high, low, close);
            }
        }

        if (cacheEnabled && cacheService != null && !allData.isEmpty()) {
            cacheService.put(cacheKey, allData, dailyDataTtl);
        }

        return allData;
    }

    /**
     * Загружает минутные свечи для симуляции (БЕЗ кеширования)
     */
    /**
     * Загружает минутные свечи для симуляции (БЕЗ кеширования)
     */
    public Map<String, List<MEUniversal.MinuteCandle>> loadMinuteCandles(Connection conn,
                                                                         List<String> symbols,
                                                                         String dateFrom,
                                                                         String dateTo) throws SQLException {

        Map<String, List<MEUniversal.MinuteCandle>> allData = new LinkedHashMap<>();

        String placeholders = String.join(",", Collections.nCopies(symbols.size(), "?"));
        String sql = String.format("""
        SELECT symbol, begin_time, close
        FROM minute_candles
        WHERE symbol IN (%s)
          AND toDate(begin_time) >= ? AND toDate(begin_time) <= ?
        ORDER BY symbol, begin_time
        """, placeholders);

        try (PreparedStatement stmt = conn.prepareStatement(sql)) {
            int idx = 1;
            for (String symbol : symbols) {
                stmt.setString(idx++, symbol);
            }
            stmt.setString(idx++, dateFrom);
            stmt.setString(idx, dateTo);

            stmt.setFetchSize(10000);

            try (ResultSet rs = stmt.executeQuery()) {
                while (rs.next()) {
                    String symbol = rs.getString("symbol");
                    long timestamp = rs.getTimestamp("begin_time").getTime();
                    double close = rs.getDouble("close");

                    // ИСПРАВЛЕНО: используем конструктор с long timestamp
                    MEUniversal.MinuteCandle candle = new MEUniversal.MinuteCandle(symbol, close, timestamp);
                    allData.computeIfAbsent(symbol, k -> new ArrayList<>()).add(candle);
                }
            }
        }

        return allData;
    }

    /**
     * Получить все доступные символы (с кешированием)
     */
    public List<String> getAvailableSymbols(Connection conn) {
        String cacheKey = "available-symbols";

        if (cacheEnabled && cacheService != null) {
            List<String> cached = cacheService.get(cacheKey, List.class);
            if (cached != null) {
                return cached;
            }
        }

        List<String> symbols = new ArrayList<>();
        String sql = "SELECT DISTINCT symbol FROM daily_candles ORDER BY symbol";

        try (Statement stmt = conn.createStatement();
             ResultSet rs = stmt.executeQuery(sql)) {
            while (rs.next()) {
                symbols.add(rs.getString("symbol"));
            }
        } catch (SQLException e) {
            log.error("Ошибка получения списка символов: {}", e.getMessage());
        }

        if (cacheEnabled && cacheService != null && !symbols.isEmpty()) {
            cacheService.put(cacheKey, symbols, symbolsTtl);
        }

        return symbols;
    }

    /**
     * Получить доступные даты для символа (с кешированием)
     */
    public List<String> getAvailableDates(Connection conn, String symbol) {
        String cacheKey = "available-dates:" + symbol;

        if (cacheEnabled && cacheService != null) {
            List<String> cached = cacheService.get(cacheKey, List.class);
            if (cached != null) {
                return cached;
            }
        }

        List<String> dates = new ArrayList<>();
        String sql = "SELECT DISTINCT date FROM daily_candles WHERE symbol = ? ORDER BY date";

        try (PreparedStatement stmt = conn.prepareStatement(sql)) {
            stmt.setString(1, symbol);
            ResultSet rs = stmt.executeQuery();
            while (rs.next()) {
                dates.add(rs.getString("date"));
            }
        } catch (SQLException e) {
            log.error("Ошибка получения дат: {}", e.getMessage());
        }

        if (cacheEnabled && cacheService != null && !dates.isEmpty()) {
            cacheService.put(cacheKey, dates, symbolsTtl);
        }

        return dates;
    }

    /**
     * Очистить кеш для символа
     */
    public void evictCache(String symbol) {
        if (cacheEnabled && cacheService != null) {
            cacheService.evictByPattern("*" + symbol + "*");
            log.info("🗑️ Cache evicted for symbol: {}", symbol);
        }
    }

    /**
     * Очистить весь кеш
     */
    public void evictAllCache() {
        if (cacheEnabled && cacheService != null) {
            cacheService.evictByPattern("*");
            log.info("🗑️ All cache evicted");
        }
    }

    private String buildDailyDataCacheKey(List<String> symbols, String fromDate, String toDate) {
        return String.format("daily-data:%s:%s:%s",
                String.join(",", symbols), fromDate, toDate);
    }

    /**
     * Проверяет, есть ли данные в таблице
     */
    public boolean hasData(Connection conn, String tableName) {
        String sql = "SELECT COUNT(*) FROM " + tableName + " LIMIT 1";
        try (Statement stmt = conn.createStatement();
             ResultSet rs = stmt.executeQuery(sql)) {
            return rs.next() && rs.getLong(1) > 0;
        } catch (SQLException e) {
            return false;
        }
    }

    /**
     * Получить минимальную и максимальную дату для символа
     */
    public Map<String, String> getDateRange(Connection conn, String symbol) {
        Map<String, String> range = new HashMap<>();
        String sql = "SELECT MIN(date) as min_date, MAX(date) as max_date FROM daily_candles WHERE symbol = ?";

        try (PreparedStatement stmt = conn.prepareStatement(sql)) {
            stmt.setString(1, symbol);
            ResultSet rs = stmt.executeQuery();
            if (rs.next()) {
                range.put("min", rs.getString("min_date"));
                range.put("max", rs.getString("max_date"));
            }
        } catch (SQLException e) {
            log.error("Ошибка получения диапазона дат: {}", e.getMessage());
        }

        return range;
    }

    /**
     * Внутренний класс для хранения дневных данных
     */
    public static class DailyHistory {
        public final List<Double> highs = new ArrayList<>();
        public final List<Double> lows = new ArrayList<>();
        public final List<Double> closes = new ArrayList<>();
        public final List<String> dates = new ArrayList<>();

        public void add(String date, double high, double low, double close) {
            dates.add(date);
            highs.add(high);
            lows.add(low);
            closes.add(close);
        }

        public int size() {
            return dates.size();
        }

        public boolean hasEnoughData(int minRequired) {
            return dates.size() >= minRequired;
        }
    }

    /**
     * Загружает цены закрытия для всех символов и дат
     */
    public Map<String, Map<String, BigDecimal>> loadDailyPrices(Connection conn,
                                                                Set<String> symbols, String fromDate, String toDate) throws SQLException {

        Map<String, Map<String, BigDecimal>> prices = new HashMap<>();

        if (symbols == null || symbols.isEmpty()) {
            return prices;
        }

        String placeholders = String.join(",", Collections.nCopies(symbols.size(), "?"));
        String sql = String.format("""
        SELECT symbol, date, close
        FROM daily_candles
        WHERE symbol IN (%s)
          AND date >= ? AND date <= ?
        ORDER BY symbol, date
        """, placeholders);

        try (PreparedStatement stmt = conn.prepareStatement(sql)) {
            int idx = 1;
            for (String symbol : symbols) {
                stmt.setString(idx++, symbol);
            }
            stmt.setString(idx++, fromDate);
            stmt.setString(idx, toDate);

            stmt.setFetchSize(10000);

            try (ResultSet rs = stmt.executeQuery()) {
                while (rs.next()) {
                    String symbol = rs.getString("symbol");
                    String date = rs.getString("date");
                    BigDecimal close = rs.getBigDecimal("close");

                    prices.computeIfAbsent(symbol, k -> new HashMap<>()).put(date, close);
                }
            }
        }

        return prices;
    }
}