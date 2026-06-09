package com.example.Univers.config;

import com.clickhouse.jdbc.ClickHouseDataSource;
import com.example.Univers.logging.Logger;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.stereotype.Component;

import jakarta.annotation.PostConstruct;
import jakarta.annotation.PreDestroy;
import java.sql.Connection;
import java.sql.SQLException;
import java.util.Properties;

@Component
public class ClickHouseConfig {

    private final Logger log = Logger.getLogger(ClickHouseConfig.class);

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

    private String url;
    private ClickHouseDataSource dataSource;
    private volatile boolean initialized = false;

    @PostConstruct
    public void init() {
        this.url = String.format("jdbc:clickhouse://%s:%d/%s", host, port, database);
        Properties props = new Properties();
        props.setProperty("user", user);
        props.setProperty("password", password);
        props.setProperty("socket_timeout", "60000");
        props.setProperty("connect_timeout", "30000");

        try {
            this.dataSource = new ClickHouseDataSource(url, props);
            initialized = true;
            log.info("✅ ClickHouseConfig initialized with URL: {}", url);
        } catch (SQLException e) {
            log.error("❌ Failed to initialize ClickHouse data source: {}", e.getMessage());
            log.warning("   ClickHouse may be unavailable. Check connection settings.");
            // Не бросаем исключение, чтобы приложение всё равно стартовало
            this.dataSource = null;
            initialized = false;
        }
    }

    public Connection getConnection() throws SQLException {
        if (dataSource == null) {
            throw new SQLException("ClickHouse data source is not initialized. Check configuration.");
        }
        return dataSource.getConnection();
    }

    public boolean isInitialized() {
        return initialized;
    }

    @PreDestroy
    public void cleanup() {
        log.info("🧹 Closing ClickHouseConfig resources...");
        dataSource = null;
        log.info("   ✅ ClickHouse data source cleared");
    }
}