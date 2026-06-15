package com.example.Ingestion;

import com.fasterxml.jackson.core.JsonParser;
import com.fasterxml.jackson.core.JsonToken;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.clickhouse.jdbc.ClickHouseDataSource;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.stereotype.Component;

import java.sql.*;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.Paths;
import java.sql.Date;
import java.time.LocalDate;
import java.time.LocalDateTime;
import java.time.format.DateTimeFormatter;
import java.util.*;
import java.util.stream.Collectors;

@Component
public class DumpLoader {

    private static final DateTimeFormatter FMT = DateTimeFormatter.ofPattern("yyyy-MM-dd HH:mm:ss");
    private static final int BATCH_SIZE = 10000;
    private static final int MAX_RETRIES = 3;

    @Value("${clickhouse.host:clickhouse}")
    private String clickHouseHost;

    @Value("${clickhouse.port:8123}")
    private int clickHousePort;

    @Value("${clickhouse.user:default}")
    private String clickHouseUser;

    @Value("${clickhouse.password:}")
    private String clickHousePassword;

    @Value("${clickhouse.db:trading_db}")
    private String database;

    @Value("${dumps.path:/data/dumps}")
    private String dumpsPath;

    private String clickHouseUrl;
    private final ObjectMapper mapper = new ObjectMapper();

    @jakarta.annotation.PostConstruct
    public void init() {
        this.clickHouseUrl = String.format("jdbc:clickhouse://%s:%d/%s?jdbcCompliant=false",
                clickHouseHost, clickHousePort, database);
    }

    public void loadAll() {
        log("========== НАЧАЛО ЗАГРУЗКИ ==========");
        log("📂 Путь к дампам: " + dumpsPath);

        createTablesIfNotExist();

        Path dir = Paths.get(dumpsPath);
        if (!Files.exists(dir)) {
            throw new RuntimeException("❌ Директория не найдена: " + dumpsPath);
        }

        try {
            // Получаем дату последней загрузки из маркерного файла
            LocalDate lastLoadDate = getLastLoadDate();
            LocalDate today = LocalDate.now();

            log("📅 Дата в маркере: " + (lastLoadDate != null ? lastLoadDate : "нет маркера"));
            log("📅 Сегодняшняя дата: " + today);

            // ГЛАВНОЕ УСЛОВИЕ: если дата в маркере СОВПАДАЕТ с сегодняшней - пропускаем
            if (lastLoadDate != null && lastLoadDate.equals(today)) {
                log("✅ Загрузка уже выполнялась сегодня. Пропускаем.");
                log("========== ЗАГРУЗКА ПРОПУЩЕНА ==========");
                return;
            }

            List<Path> allFiles = Files.walk(dir)
                    .filter(Files::isRegularFile)
                    .filter(p -> p.toString().endsWith(".json"))
                    .filter(p -> !p.getFileName().toString().contains("collector_progress"))
                    .toList();

            log("📄 Найдено файлов: " + allFiles.size());

            if (allFiles.isEmpty()) {
                log("✅ Нет файлов для загрузки");
                return;
            }

            long totalCandles = 0;
            int totalFiles = 0;
            long startTime = System.currentTimeMillis();

            try (Connection conn = getConnection()) {
               // conn.setAutoCommit(false);

                try (Statement stmt = conn.createStatement()) {
                    stmt.execute("SET mutations_sync = 0");
                    stmt.execute("SET optimize_on_insert = 0");
                }

                try (PreparedStatement pstmt = conn.prepareStatement(
                        "INSERT INTO minute_candles (symbol, open, high, low, close, volume, begin_time, end_time) " +
                                "VALUES (?, ?, ?, ?, ?, ?, ?, ?)")) {

                    for (Path file : allFiles) {
                        long count = processFile(file, pstmt);
                        totalFiles++;
                        totalCandles += count;

                        if (totalFiles % 10 == 0) {
                            //conn.commit();
                        }
                    }
                    //conn.commit();
                }
            }

            long loadTime = (System.currentTimeMillis() - startTime) / 1000;
            log(String.format("📊 Загружено: %d файлов, %s свечей за %d сек",
                    totalFiles, formatNumber(totalCandles), loadTime));

            if (totalCandles > 0) {
                // ДЕДУПЛИКАЦИЯ - удаляем дубликаты
                log("🔄 Запуск дедупликации таблиц...");
                runDeduplication();

                log("🔄 Агрегация...");
                incrementalAggregate();

                // СОХРАНЯЕМ СЕГОДНЯШНЮЮ ДАТУ в маркер
                saveLastLoadDate(today);
            }

            verifyTables();

            log("✅ Загрузка завершена за " + (System.currentTimeMillis() - startTime) / 1000 + " сек");
            log("========== ЗАГРУЗКА ЗАВЕРШЕНА ==========");

        } catch (Exception e) {
            throw new RuntimeException("Ошибка загрузки: " + e.getMessage(), e);
        }
    }

    /**
     * Выполняет дедупликацию всех таблиц
     */
    private void runDeduplication() {
        String[] tables = {"minute_candles", "hour_candles", "daily_candles", "week_candles", "month_candles"};

        try (Connection conn = getConnection();
             Statement stmt = conn.createStatement()) {

            for (String table : tables) {
                log(String.format("  🧹 Дедупликация таблицы %s...", table));
                try {
                    // Используем FINAL DEDUPLICATE для полной очистки
                    stmt.execute(String.format("OPTIMIZE TABLE %s FINAL DEDUPLICATE", table));
                    log(String.format("  ✅ Таблица %s дедуплицирована", table));
                } catch (SQLException e) {
                    log(String.format("  ⚠️ Ошибка дедупликации %s: %s", table, e.getMessage()));
                }

                // Небольшая пауза между таблицами, чтобы не нагружать БД
                try {
                    Thread.sleep(500);
                } catch (InterruptedException ignored) {}
            }

        } catch (SQLException e) {
            log("⚠️ Ошибка при выполнении дедупликации: " + e.getMessage());
        }
    }

    /**
     * Дедупликация только для указанной таблицы и диапазона дат (опционально)
     */
    private void deduplicateTable(String table, LocalDate fromDate, LocalDate toDate) {
        try (Connection conn = getConnection();
             Statement stmt = conn.createStatement()) {

            String partitionCondition = "";
            if (fromDate != null && toDate != null) {
                // Для партиционированных таблиц можно указать конкретные партиции
                for (int year = fromDate.getYear(); year <= toDate.getYear(); year++) {
                    for (int month = 1; month <= 12; month++) {
                        if (year == fromDate.getYear() && month < fromDate.getMonthValue()) continue;
                        if (year == toDate.getYear() && month > toDate.getMonthValue()) break;

                        String partition = String.format("%d%02d", year, month);
                        try {
                            stmt.execute(String.format("OPTIMIZE TABLE %s PARTITION %s FINAL DEDUPLICATE", table, partition));
                            log(String.format("    Дедупликация партиции %s таблицы %s", partition, table));
                        } catch (SQLException e) {
                            // Игнорируем ошибки для отсутствующих партиций
                        }
                    }
                }
            } else {
                // Дедупликация всей таблицы
                stmt.execute(String.format("OPTIMIZE TABLE %s FINAL DEDUPLICATE", table));
            }

        } catch (SQLException e) {
            log(String.format("  ⚠️ Ошибка дедупликации %s: %s", table, e.getMessage()));
        }
    }

    /**
     * Дедупликация только последних загруженных данных (быстрее)
     */
    private void deduplicateRecentData(LocalDate fromDate) {
        try (Connection conn = getConnection();
             Statement stmt = conn.createStatement()) {

            log("  🧹 Быстрая дедупликация последних данных...");

            // Получаем список партиций за последние 2 месяца
            int currentYear = LocalDate.now().getYear();
            int currentMonth = LocalDate.now().getMonthValue();

            for (int i = 0; i < 3; i++) { // последние 3 месяца
                int month = currentMonth - i;
                int year = currentYear;
                if (month <= 0) {
                    month += 12;
                    year--;
                }
                String partition = String.format("%d%02d", year, month);

                try {
                    stmt.execute(String.format("OPTIMIZE TABLE minute_candles PARTITION %s FINAL DEDUPLICATE", partition));
                    log(String.format("    Дедупликация партиции %s", partition));
                } catch (SQLException e) {
                    // Партиция может не существовать
                }
            }

        } catch (SQLException e) {
            log("⚠️ Ошибка быстрой дедупликации: " + e.getMessage());
        }
    }

    private void createTablesIfNotExist() {
        log("🔄 Проверка/создание таблиц...");

        try (Connection conn = getConnection();
             Statement stmt = conn.createStatement()) {

            String[] tables = {
                    """
                CREATE TABLE IF NOT EXISTS minute_candles (
                    symbol String,
                    open Float64,
                    high Float64,
                    low Float64,
                    close Float64,
                    volume UInt64,
                    begin_time DateTime,
                    end_time DateTime,
                    load_time DateTime DEFAULT now()
                ) ENGINE = ReplacingMergeTree(load_time)
                ORDER BY (symbol, begin_time)
                PARTITION BY toYYYYMM(begin_time)
                """,

                    """
                CREATE TABLE IF NOT EXISTS hour_candles (
                    symbol String,
                    open Decimal(10, 3),
                    high Decimal(10, 3),
                    low Decimal(10, 3),
                    close Decimal(10, 3),
                    volume UInt64,
                    hour_start DateTime,
                    year UInt16,
                    month UInt8,
                    day UInt8,
                    hour UInt8,
                    candles_count UInt32,
                    load_time DateTime DEFAULT now()
                ) ENGINE = ReplacingMergeTree(load_time)
                ORDER BY (symbol, hour_start)
                PARTITION BY toYYYYMM(hour_start)
                """,

                    """
                CREATE TABLE IF NOT EXISTS daily_candles (
                    symbol String,
                    open Decimal(10, 3),
                    high Decimal(10, 3),
                    low Decimal(10, 3),
                    close Decimal(10, 3),
                    volume UInt64,
                    date Date,
                    candles_count UInt32,
                    load_time DateTime DEFAULT now()
                ) ENGINE = ReplacingMergeTree(load_time)
                ORDER BY (symbol, date)
                PARTITION BY toYYYYMM(date)
                """,

                    """
                CREATE TABLE IF NOT EXISTS week_candles (
                    symbol String,
                    open Decimal(10, 3),
                    high Decimal(10, 3),
                    low Decimal(10, 3),
                    close Decimal(10, 3),
                    volume UInt64,
                    week_start Date,
                    year UInt16,
                    week_num UInt8,
                    candles_count UInt32,
                    load_time DateTime DEFAULT now()
                ) ENGINE = ReplacingMergeTree(load_time)
                ORDER BY (symbol, week_start)
                PARTITION BY year
                """,

                    """
                CREATE TABLE IF NOT EXISTS month_candles (
                    symbol String,
                    open Decimal(10, 3),
                    high Decimal(10, 3),
                    low Decimal(10, 3),
                    close Decimal(10, 3),
                    volume UInt64,
                    month_start Date,
                    year UInt16,
                    month UInt8,
                    candles_count UInt32,
                    load_time DateTime DEFAULT now()
                ) ENGINE = ReplacingMergeTree(load_time)
                ORDER BY (symbol, month_start)
                PARTITION BY year
                """
            };

            for (String sql : tables) {
                stmt.execute(sql);
            }

            // Индексы
            String[] indexes = {
                    "ALTER TABLE minute_candles ADD INDEX IF NOT EXISTS idx_symbol_begin (symbol, begin_time) TYPE minmax GRANULARITY 1",
                    "ALTER TABLE hour_candles ADD INDEX IF NOT EXISTS idx_symbol_hour (symbol, hour_start) TYPE minmax GRANULARITY 1",
                    "ALTER TABLE daily_candles ADD INDEX IF NOT EXISTS idx_symbol_date (symbol, date) TYPE minmax GRANULARITY 1",
                    "ALTER TABLE week_candles ADD INDEX IF NOT EXISTS idx_symbol_week (symbol, week_start) TYPE minmax GRANULARITY 1",
                    "ALTER TABLE month_candles ADD INDEX IF NOT EXISTS idx_symbol_month (symbol, month_start) TYPE minmax GRANULARITY 1"
            };

            for (String sql : indexes) {
                try {
                    stmt.execute(sql);
                } catch (SQLException ignored) {}
            }

            log("✅ Таблицы созданы/проверены (ReplacingMergeTree)");

        } catch (SQLException e) {
            throw new RuntimeException("Ошибка создания таблиц: " + e.getMessage(), e);
        }
    }

    private void incrementalAggregate() {
        try (Connection conn = getConnection();
             Statement stmt = conn.createStatement()) {

            // Получаем максимальную дату в агрегированных таблицах
            String maxDateSql = "SELECT MAX(date) FROM daily_candles";
            ResultSet rs = stmt.executeQuery(maxDateSql);
            rs.next();
            Date lastAggregatedDate = rs.getDate(1);

            LocalDate fromDate;
            if (lastAggregatedDate != null) {
                fromDate = lastAggregatedDate.toLocalDate();
            } else {
                fromDate = LocalDate.now().minusYears(1);
            }

            log(String.format("  Агрегация с даты: %s", fromDate));

            // Часовые свечи (только за новые даты)
            stmt.execute(String.format("""
                INSERT INTO hour_candles (symbol, open, high, low, close, volume, hour_start, year, month, day, hour, candles_count)
                SELECT
                    symbol,
                    any(open) as open,
                    max(high) as high,
                    min(low) as low,
                    any(close) as close,
                    sum(volume) as volume,
                    toStartOfHour(begin_time) as hour_start,
                    toYear(toStartOfHour(begin_time)) as year,
                    toMonth(toStartOfHour(begin_time)) as month,
                    toDayOfMonth(toStartOfHour(begin_time)) as day,
                    toHour(toStartOfHour(begin_time)) as hour,
                    count() as candles_count
                FROM minute_candles
                WHERE toDate(begin_time) >= '%s'
                GROUP BY symbol, toStartOfHour(begin_time)
                """, fromDate));

            // Дневные свечи
            stmt.execute(String.format("""
                INSERT INTO daily_candles (symbol, open, high, low, close, volume, date, candles_count)
                SELECT
                    symbol,
                    any(open) as open,
                    max(high) as high,
                    min(low) as low,
                    any(close) as close,
                    sum(volume) as volume,
                    toDate(begin_time) as date,
                    count() as candles_count
                FROM minute_candles
                WHERE toDate(begin_time) >= '%s'
                GROUP BY symbol, toDate(begin_time)
                """, fromDate));

            // Недельные свечи
            stmt.execute(String.format("""
                INSERT INTO week_candles (symbol, open, high, low, close, volume, week_start, year, week_num, candles_count)
                SELECT
                    symbol,
                    any(open) as open,
                    max(high) as high,
                    min(low) as low,
                    any(close) as close,
                    sum(volume) as volume,
                    toMonday(toDate(begin_time)) as week_start,
                    toYear(toDate(begin_time)) as year,
                    toWeek(toDate(begin_time)) as week_num,
                    count() as candles_count
                FROM minute_candles
                WHERE toDate(begin_time) >= '%s'
                GROUP BY symbol, toMonday(toDate(begin_time)), toYear(toDate(begin_time)), toWeek(toDate(begin_time))
                """, fromDate));

            // Месячные свечи
            stmt.execute(String.format("""
                INSERT INTO month_candles (symbol, open, high, low, close, volume, month_start, year, month, candles_count)
                SELECT
                    symbol,
                    any(open) as open,
                    max(high) as high,
                    min(low) as low,
                    any(close) as close,
                    sum(volume) as volume,
                    toStartOfMonth(date) as month_start,
                    toYear(date) as year,
                    toMonth(date) as month,
                    count() as candles_count
                FROM daily_candles
                WHERE date >= '%s'
                GROUP BY symbol, toStartOfMonth(date), toYear(date), toMonth(date)
                """, fromDate));

            log("✅ Инкрементальная агрегация завершена");

        } catch (SQLException e) {
            log("⚠️ Ошибка агрегации: " + e.getMessage());
        }
    }

    private LocalDate getLastLoadDate() {
        Path markerFile = getMarkerFilePath();
        try {
            if (Files.exists(markerFile) && Files.isRegularFile(markerFile)) {
                String dateStr = Files.readString(markerFile).trim();
                if (!dateStr.isEmpty()) {
                    return LocalDate.parse(dateStr);
                }
            }
        } catch (Exception e) {
            log("⚠️ Ошибка чтения даты: " + e.getMessage());
        }
        return null;
    }

    private void saveLastLoadDate(LocalDate date) {
        Path markerFile = getMarkerFilePath();
        try {
            Path parent = markerFile.getParent();
            if (parent != null && !Files.exists(parent)) {
                Files.createDirectories(parent);
            }
            Files.writeString(markerFile, date.toString());
            log("📅 Сохранена дата в файл: " + markerFile + " = " + date);
        } catch (Exception e) {
            log("⚠️ Ошибка сохранения даты: " + e.getMessage());
        }
    }

    private Path getMarkerFilePath() {
        return Paths.get(dumpsPath, ".last_loaded_date");
    }

    private void verifyTables() {
        log("🔍 Проверка таблиц:");

        try (Connection conn = getConnection();
             Statement stmt = conn.createStatement()) {

            String[] tables = {"minute_candles", "hour_candles", "daily_candles", "week_candles", "month_candles"};

            for (String table : tables) {
                try {
                    ResultSet rs = stmt.executeQuery("SELECT COUNT(*) FROM " + table);
                    if (rs.next()) {
                        log(String.format("  %s: %s записей", table, formatNumber(rs.getLong(1))));
                    }
                } catch (SQLException e) {
                    log(String.format("  %s: ошибка - %s", table, e.getMessage()));
                }
            }
        } catch (SQLException e) {
            log("⚠️ Ошибка проверки: " + e.getMessage());
        }
    }

    private long processFile(Path file, PreparedStatement pstmt) throws Exception {
        String filename = file.getFileName().toString();

        if (filename.contains("collector_progress") || filename.contains("progress")) {
            return 0;
        }

        String symbol = extractSymbolFromFilename(file);
        long count = 0;
        int batchSize = 0;
        boolean hasError = false;

        try (JsonParser parser = mapper.getFactory().createParser(file.toFile())) {
            while (parser.nextToken() != null) {
                if (parser.currentToken() == JsonToken.FIELD_NAME
                        && "candles".equals(parser.currentName())) {
                    parser.nextToken();
                    break;
                }
            }

            if (parser.currentToken() != JsonToken.START_ARRAY) {
                return 0;
            }

            while (parser.nextToken() != JsonToken.END_ARRAY) {
                if (parser.currentToken() == JsonToken.START_ARRAY) {
                    @SuppressWarnings("unchecked")
                    List<Object> arr = parser.readValueAs(List.class);
                    if (arr.size() >= 8) {
                        try {
                            double open = ((Number) arr.get(0)).doubleValue();
                            double close = ((Number) arr.get(1)).doubleValue();
                            double high = ((Number) arr.get(2)).doubleValue();
                            double low = ((Number) arr.get(3)).doubleValue();
                            long volume = ((Number) arr.get(5)).longValue();
                            String beginTime = arr.get(6).toString();
                            String endTime = arr.get(7).toString();

                            pstmt.setString(1, symbol);
                            pstmt.setDouble(2, open);
                            pstmt.setDouble(3, high);
                            pstmt.setDouble(4, low);
                            pstmt.setDouble(5, close);
                            pstmt.setLong(6, volume);
                            pstmt.setString(7, beginTime);
                            pstmt.setString(8, endTime);
                            pstmt.addBatch();
                            count++;
                            batchSize++;

                            if (batchSize >= BATCH_SIZE) {
                                executeBatchWithRetry(pstmt);
                                batchSize = 0;
                            }
                        } catch (Exception e) {
                            if (!hasError) {
                                log("  ⚠️ " + filename + " - ошибка парсинга: " + e.getMessage());
                                hasError = true;
                            }
                        }
                    }
                }
            }

            if (batchSize > 0) {
                executeBatchWithRetry(pstmt);
            }
        }

        if (count > 0) {
            log(String.format("  %s: %s свечей", filename, formatNumber(count)));
        }
        return count;
    }

    private void executeBatchWithRetry(PreparedStatement pstmt) {
        int retries = 0;
        while (retries < MAX_RETRIES) {
            try {
                pstmt.executeBatch();
                return;
            } catch (BatchUpdateException e) {
                retries++;
                if (retries >= MAX_RETRIES) {
                    log("  ❌ Batch insert failed after " + MAX_RETRIES + " retries");
                }
                try {
                    Thread.sleep(1000 * retries);
                } catch (InterruptedException ie) {
                    Thread.currentThread().interrupt();
                }
            } catch (SQLException e) {
                log("  ❌ SQL error: " + e.getMessage());
                return;
            }
        }
    }

    private String extractSymbolFromFilename(Path file) {
        String filename = file.getFileName().toString();
        String nameWithoutExt = filename.replace(".json", "");
        String[] parts = nameWithoutExt.split("_");
        return parts.length > 0 ? parts[0] : "UNKNOWN";
    }

    private Connection getConnection() throws SQLException {
        Properties props = new Properties();
        props.setProperty("user", clickHouseUser);
        props.setProperty("password", clickHousePassword);
        props.setProperty("socket_timeout", "60000");
        props.setProperty("connect_timeout", "30000");

        ClickHouseDataSource dataSource = new ClickHouseDataSource(clickHouseUrl, props);
        return dataSource.getConnection();
    }

    private String formatNumber(long n) {
        return String.format("%,d", n).replace(',', ' ');
    }

    private void log(String msg) {
        System.out.println(LocalDateTime.now().format(FMT) + " " + msg);
    }
}