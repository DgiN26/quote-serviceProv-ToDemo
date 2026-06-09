/*
package com.example.Univers.config;

import com.example.Univers.logging.Logger;
import com.clickhouse.jdbc.ClickHouseDataSource;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.boot.context.event.ApplicationReadyEvent;
import org.springframework.context.event.EventListener;
import org.springframework.stereotype.Component;

import jakarta.annotation.PostConstruct;
import java.sql.*;
import java.util.Properties;

*/
/**
 * Установщик SQL функций для ClickHouse
 * Запускается автоматически при старте приложения
 *//*

@Component
public class ClickHouseFunctionInstaller {

    private final Logger log = Logger.getLogger(ClickHouseFunctionInstaller.class);

    @Value("${clickhouse.host:localhost}")
    private String clickHouseHost;

    @Value("${clickhouse.port:8123}")
    private int clickHousePort;

    @Value("${clickhouse.user:default}")
    private String clickHouseUser;

    @Value("${clickhouse.password:}")
    private String clickHousePassword;

    @Value("${clickhouse.db:trading_db}")
    private String database;

    @Value("${clickhouse.functions.auto-install:true}")
    private boolean autoInstall;

    private String clickHouseUrl;
    private boolean functionsInstalled = false;

    @PostConstruct
    public void init() {
        this.clickHouseUrl = String.format("jdbc:clickhouse://%s:%d/%s",
                clickHouseHost, clickHousePort, database);
    }

    @EventListener(ApplicationReadyEvent.class)
    public void installFunctions() {
        if (!autoInstall) {
            log.info("⏭️ Автоустановка SQL функций отключена (clickhouse.functions.auto-install=false)");
            return;
        }

        log.info("🔄 Проверка и установка SQL функций в ClickHouse...");

        try (Connection conn = getClickHouseConnection()) {
            // Проверяем, установлены ли функции
            if (areFunctionsInstalled(conn)) {
                log.info("✅ SQL функции уже установлены");
                functionsInstalled = true;
                return;
            }

            // Устанавливаем функции
            installAllFunctions(conn);
            functionsInstalled = true;
            log.info("✅ Все SQL функции успешно установлены");

        } catch (SQLException e) {
            log.error("❌ Ошибка при установке SQL функций: {}", e.getMessage());
            log.warning("   Функции будут установлены при следующем запуске");
        }
    }

    */
/**
     * Проверяет, установлены ли функции
     *//*

    private boolean areFunctionsInstalled(Connection conn) throws SQLException {
        String checkSql = """
            SELECT COUNT(*) 
            FROM system.functions 
            WHERE name IN ('rsi_custom', 'macd_custom', 'bb_upper', 'bb_middle', 'bb_lower', 
                           'stoch_k', 'stoch_d', 'adx_custom', 'keltner_upper', 'keltner_lower')
        """;

        try (Statement stmt = conn.createStatement();
             ResultSet rs = stmt.executeQuery(checkSql)) {
            if (rs.next()) {
                return rs.getInt(1) >= 5; // Хотя бы 5 основных функций
            }
        }
        return false;
    }

    */
/**
     * Устанавливает все SQL функции
     *//*

    private void installAllFunctions(Connection conn) throws SQLException {
        log.info("   📥 Установка SQL функций...");

        // Список всех функций
        String[] functions = {
                createRsiFunction(),
                createMacdFunction(),
                createBbUpperFunction(),
                createBbMiddleFunction(),
                createBbLowerFunction(),
                createStochKFunction(),
                createStochDFunction(),
                createAdxFunction(),
                createKeltnerUpperFunction(),
                createKeltnerLowerFunction()
        };

        int installed = 0;
        try (Statement stmt = conn.createStatement()) {
            for (String sql : functions) {
                try {
                    stmt.execute(sql);
                    installed++;
                } catch (SQLException e) {
                    if (!e.getMessage().contains("already exists")) {
                        log.warning("      Ошибка при создании функции: {}", e.getMessage());
                    }
                }
            }
        }

        log.info("   ✅ Установлено функций: {}/{}", installed, functions.length);
    }

    */
/**
     * RSI функция
     *//*

    private String createRsiFunction() {
        return """
            CREATE OR REPLACE FUNCTION rsi_custom AS (close Float64, period UInt16) -> 
            (
                WITH 
                    changes AS (
                        SELECT 
                            close - lagInFrame(close, 1, close) OVER (ORDER BY (SELECT 1)) as change
                    ),
                    gains_losses AS (
                        SELECT 
                            avgIf(change, change > 0) OVER (ROWS BETWEEN period-1 PRECEDING AND CURRENT ROW) as avg_gain,
                            avgIf(-change, change < 0) OVER (ROWS BETWEEN period-1 PRECEDING AND CURRENT ROW) as avg_loss
                        FROM changes
                    )
                SELECT 100 - (100 / (1 + (avg_gain / NULLIF(avg_loss, 0))))
                FROM gains_losses
            )
            """;
    }

    */
/**
     * MACD функция
     *//*

    private String createMacdFunction() {
        return """
            CREATE OR REPLACE FUNCTION macd_custom AS (close Float64, fast UInt16, slow UInt16, signal UInt16) ->
            (
                WITH 
                    ema_calc AS (
                        SELECT 
                            avg(close) OVER (ROWS BETWEEN fast-1 PRECEDING AND CURRENT ROW) as ema_fast,
                            avg(close) OVER (ROWS BETWEEN slow-1 PRECEDING AND CURRENT ROW) as ema_slow
                    ),
                    macd_calc AS (
                        SELECT 
                            ema_fast - ema_slow as macd_line,
                            avg(ema_fast - ema_slow) OVER (ROWS BETWEEN signal-1 PRECEDING AND CURRENT ROW) as signal_line
                        FROM ema_calc
                    )
                SELECT 
                    macd_line,
                    signal_line,
                    macd_line - signal_line as histogram
                FROM macd_calc
            )
            """;
    }

    */
/**
     * Bollinger Upper Band
     *//*

    private String createBbUpperFunction() {
        return """
            CREATE OR REPLACE FUNCTION bb_upper AS (price Float64, period UInt16, k Float64) ->
            (
                SELECT avg(price) OVER (ROWS BETWEEN period-1 PRECEDING AND CURRENT ROW) + 
                       k * stddevPop(price) OVER (ROWS BETWEEN period-1 PRECEDING AND CURRENT ROW)
            )
            """;
    }

    */
/**
     * Bollinger Middle Band
     *//*

    private String createBbMiddleFunction() {
        return """
            CREATE OR REPLACE FUNCTION bb_middle AS (price Float64, period UInt16) ->
            (
                SELECT avg(price) OVER (ROWS BETWEEN period-1 PRECEDING AND CURRENT ROW)
            )
            """;
    }

    */
/**
     * Bollinger Lower Band
     *//*

    private String createBbLowerFunction() {
        return """
            CREATE OR REPLACE FUNCTION bb_lower AS (price Float64, period UInt16, k Float64) ->
            (
                SELECT avg(price) OVER (ROWS BETWEEN period-1 PRECEDING AND CURRENT ROW) - 
                       k * stddevPop(price) OVER (ROWS BETWEEN period-1 PRECEDING AND CURRENT ROW)
            )
            """;
    }

    */
/**
     * Stochastic %K
     *//*

    private String createStochKFunction() {
        return """
            CREATE OR REPLACE FUNCTION stoch_k AS (high Float64, low Float64, close Float64, k_period UInt16) ->
            (
                SELECT 100 * (close - min_low) / (max_high - min_low)
                FROM (
                    SELECT 
                        min(low) OVER (ROWS BETWEEN k_period-1 PRECEDING AND CURRENT ROW) as min_low,
                        max(high) OVER (ROWS BETWEEN k_period-1 PRECEDING AND CURRENT ROW) as max_high
                )
            )
            """;
    }

    */
/**
     * Stochastic %D (SMA of %K)
     *//*

    private String createStochDFunction() {
        return """
            CREATE OR REPLACE FUNCTION stoch_d AS (high Float64, low Float64, close Float64, k_period UInt16, d_period UInt16) ->
            (
                SELECT avg(k_value) OVER (ROWS BETWEEN d_period-1 PRECEDING AND CURRENT ROW)
                FROM (
                    SELECT stoch_k(high, low, close, k_period) as k_value
                )
            )
            """;
    }

    */
/**
     * ADX функция (упрощённая)
     *//*

    private String createAdxFunction() {
        return """
            CREATE OR REPLACE FUNCTION adx_custom AS (high Float64, low Float64, close Float64, period UInt16) ->
            (
                WITH 
                    dm_calc AS (
                        SELECT 
                            CASE 
                                WHEN high - lagInFrame(high, 1, high) > lagInFrame(low, 1, low) - low 
                                     AND high - lagInFrame(high, 1, high) > 0 
                                THEN high - lagInFrame(high, 1, high)
                                ELSE 0 
                            END as plus_dm,
                            CASE 
                                WHEN lagInFrame(low, 1, low) - low > high - lagInFrame(high, 1, high) 
                                     AND lagInFrame(low, 1, low) - low > 0 
                                THEN lagInFrame(low, 1, low) - low
                                ELSE 0 
                            END as minus_dm,
                            greatest(high - low, 
                                     abs(high - lagInFrame(close, 1, close)), 
                                     abs(low - lagInFrame(close, 1, close))) as tr
                    ),
                    smoothed AS (
                        SELECT 
                            avg(plus_dm) OVER (ROWS BETWEEN period-1 PRECEDING AND CURRENT ROW) as smooth_plus,
                            avg(minus_dm) OVER (ROWS BETWEEN period-1 PRECEDING AND CURRENT ROW) as smooth_minus,
                            avg(tr) OVER (ROWS BETWEEN period-1 PRECEDING AND CURRENT ROW) as smooth_tr
                        FROM dm_calc
                    ),
                    di_calc AS (
                        SELECT 
                            100 * smooth_plus / NULLIF(smooth_tr, 0) as plus_di,
                            100 * smooth_minus / NULLIF(smooth_tr, 0) as minus_di
                        FROM smoothed
                    ),
                    dx_calc AS (
                        SELECT 100 * abs(plus_di - minus_di) / (plus_di + minus_di) as dx
                        FROM di_calc
                    )
                SELECT avg(dx) OVER (ROWS BETWEEN period-1 PRECEDING AND CURRENT ROW) as adx
                FROM dx_calc
            )
            """;
    }

    */
/**
     * Keltner Channel Upper
     *//*

    private String createKeltnerUpperFunction() {
        return """
            CREATE OR REPLACE FUNCTION keltner_upper AS (price Float64, period UInt16, multiplier Float64, atr_period UInt16) ->
            (
                SELECT avg(price) OVER (ROWS BETWEEN period-1 PRECEDING AND CURRENT ROW) + 
                       multiplier * atr_custom(high, low, close, atr_period)
            )
            """;
    }

    */
/**
     * Keltner Channel Lower
     *//*

    private String createKeltnerLowerFunction() {
        return """
            CREATE OR REPLACE FUNCTION keltner_lower AS (price Float64, period UInt16, multiplier Float64, atr_period UInt16) ->
            (
                SELECT avg(price) OVER (ROWS BETWEEN period-1 PRECEDING AND CURRENT ROW) - 
                       multiplier * atr_custom(high, low, close, atr_period)
            )
            """;
    }

    */
/**
     * Получить статус установки функций
     *//*

    public boolean isFunctionsInstalled() {
        return functionsInstalled;
    }

    */
/**
     * Принудительная переустановка функций
     *//*

    public void reinstallFunctions() {
        log.info("🔄 Принудительная переустановка SQL функций...");
        functionsInstalled = false;
        try (Connection conn = getClickHouseConnection()) {
            installAllFunctions(conn);
            functionsInstalled = true;
            log.info("✅ SQL функции переустановлены");
        } catch (SQLException e) {
            log.error("❌ Ошибка при переустановке: {}", e.getMessage());
        }
    }

    private Connection getClickHouseConnection() throws SQLException {
        Properties props = new Properties();
        props.setProperty("user", clickHouseUser);
        props.setProperty("password", clickHousePassword);
        props.setProperty("socket_timeout", "60000");
        props.setProperty("connect_timeout", "30000");

        ClickHouseDataSource dataSource = new ClickHouseDataSource(clickHouseUrl, props);
        return dataSource.getConnection();
    }
}*/
