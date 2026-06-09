package com.example.Univers.config;

import com.example.Univers.logging.Logger;
import com.clickhouse.jdbc.ClickHouseDataSource;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.boot.context.event.ApplicationReadyEvent;
import org.springframework.context.event.EventListener;
import org.springframework.stereotype.Component;

import jakarta.annotation.PostConstruct;
import jakarta.annotation.PreDestroy;
import java.sql.*;
import java.util.Properties;

/**
 * Инициализатор таблиц ClickHouse
 * Создаёт таблицы при старте, если они не существуют
 */
@Component
public class ClickHouseTableInitializer {

    private final Logger log = Logger.getLogger(ClickHouseTableInitializer.class);

    @Value("${clickhouse.host:localhost}")
    private String host;

    @Value("${clickhouse.port:8123}")
    private int port;

    @Value("${clickhouse.user:default}")
    private String user;

    @Value("${clickhouse.password:}")
    private String password;

    @Value("${clickhouse.db:trading_db}")
    private String database;

    @Value("${clickhouse.tables.auto-create:true}")
    private boolean autoCreateTables;

    private String url;
    private volatile Connection cachedConnection = null;

    @PostConstruct
    public void init() {
        this.url = String.format("jdbc:clickhouse://%s:%d/%s", host, port, database);
        log.info("ClickHouseTableInitializer initialized with URL: {}", url);
    }

    @EventListener(ApplicationReadyEvent.class)
    public void initializeTables() {
        if (!autoCreateTables) {
            log.info("⏭️ Автосоздание таблиц отключено (clickhouse.tables.auto-create=false)");
            return;
        }

        log.info("🔄 Проверка и создание таблиц в ClickHouse...");

        try (Connection conn = getClickHouseConnection()) {
            cachedConnection = conn;

            // Создаём базу данных, если нет
            createDatabaseIfNotExists(conn);

            // Создаём таблицы
            createDailyCandlesTable(conn);
            createHourCandlesTable(conn);
            createMinuteCandlesTable(conn);
            createWeekCandlesTable(conn);

            log.info("✅ Все таблицы успешно созданы/проверены");

        } catch (SQLException e) {
            log.error("❌ Ошибка при создании таблиц: {}", e.getMessage());
            log.warning("   Таблицы будут созданы при следующем запуске");
        }
    }

    /**
     * Создаёт базу данных, если не существует
     */
    private void createDatabaseIfNotExists(Connection conn) throws SQLException {
        String sql = String.format("CREATE DATABASE IF NOT EXISTS %s", database);
        try (Statement stmt = conn.createStatement()) {
            stmt.execute(sql);
            log.info("   ✅ База данных '{}' создана/существует", database);
        }
    }

    /**
     * Таблица дневных свечей
     */
    private void createDailyCandlesTable(Connection conn) throws SQLException {
        String sql = """
            CREATE TABLE IF NOT EXISTS daily_candles (
                symbol String,
                date Date,
                open Float64,
                high Float64,
                low Float64,
                close Float64,
                volume UInt64,
                updated_at DateTime DEFAULT now()
            ) ENGINE = ReplacingMergeTree(updated_at)
            PARTITION BY toYYYYMM(date)
            ORDER BY (symbol, date)
            """;

        try (Statement stmt = conn.createStatement()) {
            stmt.execute(sql);
            log.info("   ✅ Таблица 'daily_candles' создана/существует");
        }
    }

    /**
     * Таблица часовых свечей
     */
    private void createHourCandlesTable(Connection conn) throws SQLException {
        String sql = """
            CREATE TABLE IF NOT EXISTS hour_candles (
                symbol String,
                begin_time DateTime,
                open Float64,
                high Float64,
                low Float64,
                close Float64,
                volume UInt64,
                updated_at DateTime DEFAULT now()
            ) ENGINE = ReplacingMergeTree(updated_at)
            PARTITION BY toYYYYMM(begin_time)
            ORDER BY (symbol, begin_time)
            """;

        try (Statement stmt = conn.createStatement()) {
            stmt.execute(sql);
            log.info("   ✅ Таблица 'hour_candles' создана/существует");
        }
    }

    /**
     * Таблица минутных свечей
     */
    private void createMinuteCandlesTable(Connection conn) throws SQLException {
        String sql = """
            CREATE TABLE IF NOT EXISTS minute_candles (
                symbol String,
                begin_time DateTime,
                open Float64,
                high Float64,
                low Float64,
                close Float64,
                volume UInt64,
                updated_at DateTime DEFAULT now()
            ) ENGINE = ReplacingMergeTree(updated_at)
            PARTITION BY toYYYYMM(begin_time)
            ORDER BY (symbol, begin_time)
            """;

        try (Statement stmt = conn.createStatement()) {
            stmt.execute(sql);
            log.info("   ✅ Таблица 'minute_candles' создана/существует");
        }
    }

    /**
     * Таблица недельных свечей
     */
    private void createWeekCandlesTable(Connection conn) throws SQLException {
        String sql = """
            CREATE TABLE IF NOT EXISTS week_candles (
                symbol String,
                week_start Date,
                open Float64,
                high Float64,
                low Float64,
                close Float64,
                volume UInt64,
                updated_at DateTime DEFAULT now()
            ) ENGINE = ReplacingMergeTree(updated_at)
            PARTITION BY toYYYYMM(week_start)
            ORDER BY (symbol, week_start)
            """;

        try (Statement stmt = conn.createStatement()) {
            stmt.execute(sql);
            log.info("   ✅ Таблица 'week_candles' создана/существует");
        }
    }

    /**
     * Получение соединения
     */
    private Connection getClickHouseConnection() throws SQLException {
        Properties props = new Properties();
        props.setProperty("user", user);
        props.setProperty("password", password);
        props.setProperty("socket_timeout", "60000");
        props.setProperty("connect_timeout", "30000");

        ClickHouseDataSource dataSource = new ClickHouseDataSource(url, props);
        return dataSource.getConnection();
    }

    /**
     * Проверка существования таблицы
     */
    public boolean tableExists(Connection conn, String tableName) throws SQLException {
        String sql = """
            SELECT COUNT(*) 
            FROM system.tables 
            WHERE database = ? AND name = ?
            """;

        try (PreparedStatement stmt = conn.prepareStatement(sql)) {
            stmt.setString(1, database);
            stmt.setString(2, tableName);
            ResultSet rs = stmt.executeQuery();
            return rs.next() && rs.getInt(1) > 0;
        }
    }

    @PreDestroy
    public void cleanup() {
        log.info("🧹 Cleaning up ClickHouseTableInitializer resources...");
        if (cachedConnection != null) {
            try {
                if (!cachedConnection.isClosed()) {
                    cachedConnection.close();
                }
            } catch (SQLException e) {
                log.warning("   ⚠️ Error closing connection: {}", e.getMessage());
            }
        }
        log.info("   ✅ Cleanup completed");
    }
}