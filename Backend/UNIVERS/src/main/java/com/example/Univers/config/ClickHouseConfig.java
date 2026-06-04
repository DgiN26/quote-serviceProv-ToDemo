package com.example.Univers.config;

import com.clickhouse.jdbc.ClickHouseDataSource;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.stereotype.Component;

import java.sql.Connection;
import java.sql.SQLException;
import java.util.Properties;

@Component
public class ClickHouseConfig {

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

    @jakarta.annotation.PostConstruct
    public void init() {
        this.url = String.format("jdbc:clickhouse://%s:%d/%s", host, port, database);
    }

    public Connection getConnection() throws SQLException {
        Properties props = new Properties();
        props.setProperty("user", user);
        props.setProperty("password", password);
        props.setProperty("socket_timeout", "60000");
        props.setProperty("connect_timeout", "30000");

        ClickHouseDataSource dataSource = new ClickHouseDataSource(url, props);
        return dataSource.getConnection();
    }
}