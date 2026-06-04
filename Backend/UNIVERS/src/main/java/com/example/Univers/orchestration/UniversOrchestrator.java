/*
package com.example.Univers.orchestration;

import com.example.Univers.logging.Logger;
import com.example.Univers.model.CalculationRequest;
import com.example.Univers.simulation.MEUniversal;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.datatype.jsr310.JavaTimeModule;
import com.clickhouse.jdbc.ClickHouseDataSource;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.boot.context.event.ApplicationReadyEvent;
import org.springframework.context.event.EventListener;
import org.springframework.stereotype.Component;
import com.example.Univers.model.Signal;
import org.springframework.beans.factory.annotation.Autowired;
import com.example.Univers.service.DataLoadService;

import jakarta.annotation.PreDestroy;
import java.sql.*;
import java.time.LocalDateTime;
import java.util.*;

@Component
public class UniversOrchestrator {

    private final Logger log = Logger.getLogger(UniversOrchestrator.class);
    private final ObjectMapper objectMapper = new ObjectMapper()
            .registerModule(new JavaTimeModule());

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

    private String clickHouseUrl;
    private MEUniversal me;

    @EventListener(ApplicationReadyEvent.class)
    public void start() {
        initClickHouseUrl();

        log.header("UNIVERS МИКРОСЕРВИС - ClickHouse ВЕРСИЯ");
        log.info("📋 ClickHouse: {}:{}", clickHouseHost, clickHousePort);
        log.info("📊 База данных: {}", database);
        log.info("🎯 Доступные стратегии: 10");

        this.me = new MEUniversal();

        log.info("✅ Сервис запущен, ожидание запросов...");
        log.info("   Для запуска расчётов отправьте POST /api/univers/calculate");
    }

    private void initClickHouseUrl() {
        this.clickHouseUrl = String.format("jdbc:clickhouse://%s:%d/%s",
                clickHouseHost, clickHousePort, database);
    }

    */
/**
     * Главный метод обработки запроса
     *//*

    public void calculate(CalculationRequest request) {
        LocalDateTime startTime = LocalDateTime.now();
        String userId = request.getUserId();
        List<String> instruments = request.getInstruments();

        log.header("РАСЧЁТ ДЛЯ ПОЛЬЗОВАТЕЛЯ: " + userId);
        log.info("📊 Инструментов: {}", instruments.size());
        log.info("📅 Период: {} - {}", request.getFromDate(), request.getTillDate());

        try (Connection conn = getClickHouseConnection()) {
            Map<String, Object> params = request.getParameters();
            Map<String, Object> strategies = (Map<String, Object>) params.get("strategies");

            if (strategies == null || strategies.isEmpty()) {
                log.warning("Нет стратегий для расчёта!");
                return;
            }

            int processedCount = 0;

            for (Map.Entry<String, Object> entry : strategies.entrySet()) {
                String strategyName = entry.getKey();
                Map<String, Object> strategyConfig = (Map<String, Object>) entry.getValue();

                boolean enabled = (boolean) strategyConfig.getOrDefault("enabled", false);
                if (!enabled) {
                    log.info("   ⏭️ Стратегия '{}' отключена, пропускаем", strategyName);
                    continue;
                }

                processedCount++;
                log.info("   🔄 Обработка стратегии: {} [{}/{}]", strategyName, processedCount, strategies.size());

                // Получаем параметры стратегии
                Map<String, Object> oscelytorParams = (Map<String, Object>) strategyConfig.get("oscelytor");
                Map<String, Object> trendParams = (Map<String, Object>) strategyConfig.get("trend");
                Map<String, Object> lcParams = (Map<String, Object>) strategyConfig.get("lc");
                Map<String, Object> meConfig = (Map<String, Object>) strategyConfig.get("me");

                if (meConfig == null) {
                    meConfig = new HashMap<>();
                    meConfig.put("enabled", true);
                    meConfig.put("money_management", strategyConfig.get("money_management"));
                    meConfig.put("entry", strategyConfig.get("entry"));
                    meConfig.put("signal_priority", strategyConfig.get("signal_priority"));
                    meConfig.put("trend_filter", strategyConfig.get("trend_filter"));
                }

                boolean meEnabled = (boolean) meConfig.getOrDefault("enabled", false);

                if (!meEnabled) {
                    log.info("      ⏭️ ME отключена, пропускаем");
                    continue;
                }

                // Получаем сигналы из ClickHouse
                Map<String, List<Signal>> signalsList = getSignalsFromClickHouse(
                        conn, strategyName, oscelytorParams, trendParams, lcParams,
                        instruments, request.getFromDate(), request.getTillDate()
                );

                log.info("      📊 Получено сигналов: {}",
                        signalsList.values().stream().mapToInt(List::size).sum());

                if (signalsList.isEmpty()) {
                    log.info("      ⚠️ Нет сигналов для указанных параметров");
                    continue;
                }

                // Преобразуем List<Signal> в Map<String, Signal> для быстрого доступа по дате
                Map<String, Map<String, Signal>> signalMap = new HashMap<>();
                for (Map.Entry<String, List<Signal>> sigEntry : signalsList.entrySet()) {
                    Map<String, Signal> daySignalMap = new HashMap<>();
                    for (Signal s : sigEntry.getValue()) {
                        daySignalMap.put(s.getDate(), s);  // ← используем getDate()
                    }
                    signalMap.put(sigEntry.getKey(), daySignalMap);
                }

                // Загружаем минутные данные (только для дней с сигналами)
                Map<String, List<MEUniversal.MinuteCandle>> minuteData = loadMinuteCandlesForSignals(
                        conn, signalsList, request.getFromDate(), request.getTillDate()
                );

                log.info("      📊 Загружено минутных свечей: {}",
                        minuteData.values().stream().mapToInt(List::size).sum());

                // Запускаем симуляцию с преобразованной картой сигналов
                me.simulateFromData(minuteData, signalMap, strategyName, meConfig, userId);
                log.info("      ✅ Симуляция завершена");
            }

            if (processedCount == 0) {
                log.warning("⚠️ Ни одна стратегия не включена!");
            } else {
                log.success("Обработано стратегий: {}", processedCount);
            }

            log.finish("РАСЧЁТ ЗАВЕРШЁН", startTime);
            log.info("   👤 User ID: {}", userId);
            log.info("   📊 Стратегий: {}", processedCount);
            log.info("   📈 Инструментов: {}", instruments.size());

        } catch (SQLException e) {
            log.error("❌ Ошибка при работе с ClickHouse: {}", e.getMessage(), e);
        } catch (Exception e) {
            log.error("❌ Ошибка в расчётах: {}", e.getMessage(), e);
        }
    }

    */
/**
     * Получает сигналы из ClickHouse (прямой SQL запрос)
     *//*

    private Map<String, List<Signal>> getSignalsFromClickHouse(
            Connection conn, String strategyName, Map<String, Object> oscelytorParams,
            Map<String, Object> trendParams, Map<String, Object> lcParams,
            List<String> instruments, String fromDate, String toDate) throws SQLException {

        Map<String, List<Signal>> signals = new LinkedHashMap<>();

        // Формируем SQL запрос в зависимости от стратегии
        String sql = buildSignalQuery(strategyName, oscelytorParams, trendParams, lcParams, instruments, fromDate, toDate);

        log.debug("      SQL: {}", sql);

        try (Statement stmt = conn.createStatement();
             ResultSet rs = stmt.executeQuery(sql)) {

            while (rs.next()) {
                Signal signal = new Signal();
                signal.setSymbol(rs.getString("symbol"));
                signal.setDate(rs.getString("date"));
                signal.setSignalType(rs.getString("signal"));
                signal.setStrength(rs.getDouble("strength"));

                // Дополнительные поля
                if (hasColumn(rs, "rsi")) signal.setRsi(rs.getDouble("rsi"));
                if (hasColumn(rs, "macd_line")) signal.setMacdLine(rs.getDouble("macd_line"));
                if (hasColumn(rs, "histogram")) signal.setHistogram(rs.getDouble("histogram"));
                if (hasColumn(rs, "cross_type")) signal.setCrossType(rs.getString("cross_type"));
                if (hasColumn(rs, "zone")) signal.setZone(rs.getString("zone"));

                signals.computeIfAbsent(signal.getSymbol(), k -> new ArrayList<>()).add(signal);
            }
        }

        return signals;
    }

    */
/**
     * Формирует SQL запрос для получения сигналов
     *//*

    private String buildSignalQuery(String strategyName, Map<String, Object> oscParams,
                                    Map<String, Object> trendParams, Map<String, Object> lcParams,
                                    List<String> instruments, String fromDate, String toDate) {

        String instrumentsStr = String.join("','", instruments);
        String strategyLower = strategyName.toLowerCase();

        switch (strategyLower) {
            case "rsi": {
                int rsiPeriod = getIntParam(oscParams, "rsi_period", 14);
                double oversold = getDoubleParam(oscParams, "oversold", 30.0);
                double overbought = getDoubleParam(oscParams, "overbought", 70.0);

                System.out.println("🔍 RSI params: period=" + rsiPeriod +
                        ", oversold=" + oversold +
                        ", overbought=" + overbought);

                return String.format(Locale.US, """
                WITH rsi_calc AS (
                    SELECT 
                        symbol, date,
                        100 - (100 / (1 + (avg_gain / NULLIF(avg_loss, 0)))) as rsi,
                        lagInFrame(100 - (100 / (1 + (avg_gain / NULLIF(avg_loss, 0)))), 1, 50) OVER (PARTITION BY symbol ORDER BY date) as prev_rsi
                    FROM (
                        SELECT 
                            symbol, date,
                            avgIf(change, change > 0) OVER (PARTITION BY symbol ORDER BY date ROWS BETWEEN %d PRECEDING AND CURRENT ROW) as avg_gain,
                            avgIf(-change, change < 0) OVER (PARTITION BY symbol ORDER BY date ROWS BETWEEN %d PRECEDING AND CURRENT ROW) as avg_loss,
                            COUNT(*) OVER (PARTITION BY symbol ORDER BY date ROWS BETWEEN %d PRECEDING AND CURRENT ROW) as days_count
                        FROM (
                            SELECT 
                                symbol, date,
                                close - lagInFrame(close, 1, close) OVER (PARTITION BY symbol ORDER BY date) as change
                            FROM daily_candles
                            WHERE symbol IN ('%s')
                              AND date >= '%s' AND date <= '%s'
                        )
                    )
                    WHERE days_count >= %d
                )
                SELECT 
                    symbol, date,
                    CASE 
                        WHEN prev_rsi <= %f AND rsi > %f THEN 'BUY'
                        WHEN prev_rsi >= %f AND rsi < %f THEN 'SELL'
                        ELSE 'NONE'
                    END as signal,
                    1.0 as strength,
                    rsi
                FROM rsi_calc
                WHERE (prev_rsi <= %f AND rsi > %f) OR (prev_rsi >= %f AND rsi < %f)
                ORDER BY symbol, date
                """,
                        rsiPeriod - 1, rsiPeriod - 1, rsiPeriod - 1,
                        instrumentsStr, fromDate, toDate, rsiPeriod,
                        oversold, oversold, overbought, overbought,
                        oversold, oversold, overbought, overbought);
            }

            case "macd": {
                int fastPeriod = getIntParam(oscParams, "fast_period", 12);
                int slowPeriod = getIntParam(oscParams, "slow_period", 26);
                int signalPeriod = getIntParam(oscParams, "signal_period", 9);

                return String.format(Locale.US, """
                WITH ema_calc AS (
                    SELECT 
                        symbol, date, close,
                        avg(close) OVER (PARTITION BY symbol ORDER BY date ROWS BETWEEN %d PRECEDING AND CURRENT ROW) as ema_fast,
                        avg(close) OVER (PARTITION BY symbol ORDER BY date ROWS BETWEEN %d PRECEDING AND CURRENT ROW) as ema_slow,
                        COUNT(*) OVER (PARTITION BY symbol ORDER BY date ROWS BETWEEN %d PRECEDING AND CURRENT ROW) as fast_count,
                        COUNT(*) OVER (PARTITION BY symbol ORDER BY date ROWS BETWEEN %d PRECEDING AND CURRENT ROW) as slow_count
                    FROM daily_candles
                    WHERE symbol IN ('%s')
                      AND date >= '%s' AND date <= '%s'
                ),
                macd_calc AS (
                    SELECT 
                        symbol, date,
                        ema_fast - ema_slow as macd_line,
                        avg(ema_fast - ema_slow) OVER (PARTITION BY symbol ORDER BY date ROWS BETWEEN %d PRECEDING AND CURRENT ROW) as signal_line,
                        lagInFrame(ema_fast - ema_slow, 1, 0) OVER (PARTITION BY symbol ORDER BY date) as prev_macd,
                        lagInFrame(avg(ema_fast - ema_slow) OVER (PARTITION BY symbol ORDER BY date ROWS BETWEEN %d PRECEDING AND CURRENT ROW), 1, 0) OVER (PARTITION BY symbol ORDER BY date) as prev_signal
                    FROM ema_calc
                    WHERE fast_count >= %d AND slow_count >= %d
                )
                SELECT 
                    symbol, date,
                    CASE 
                        WHEN macd_line > signal_line AND prev_macd <= prev_signal THEN 'BUY'
                        WHEN macd_line < signal_line AND prev_macd >= prev_signal THEN 'SELL'
                        ELSE 'NONE'
                    END as signal,
                    1.0 as strength
                FROM macd_calc
                WHERE signal != 'NONE'
                ORDER BY symbol, date
                """,
                        fastPeriod - 1, slowPeriod - 1, fastPeriod - 1, slowPeriod - 1,
                        instrumentsStr, fromDate, toDate,
                        signalPeriod - 1, signalPeriod - 1, fastPeriod, slowPeriod);
            }

            case "bollinger": {
                int bbPeriod = getIntParam(oscParams, "bb_period", 20);
                double bbK = getDoubleParam(oscParams, "bb_k", 2.0);

                return String.format(Locale.US, """
                WITH bollinger AS (
                    SELECT 
                        symbol, date, close,
                        avg(close) OVER (PARTITION BY symbol ORDER BY date ROWS BETWEEN %d PRECEDING AND CURRENT ROW) as middle,
                        stddevPop(close) OVER (PARTITION BY symbol ORDER BY date ROWS BETWEEN %d PRECEDING AND CURRENT ROW) as std,
                        COUNT(*) OVER (PARTITION BY symbol ORDER BY date ROWS BETWEEN %d PRECEDING AND CURRENT ROW) as days_count
                    FROM daily_candles
                    WHERE symbol IN ('%s')
                      AND date >= '%s' AND date <= '%s'
                )
                SELECT 
                    symbol, date,
                    CASE 
                        WHEN close < (middle - %f * std) THEN 'BUY'
                        WHEN close > (middle + %f * std) THEN 'SELL'
                        ELSE 'NONE'
                    END as signal,
                    CASE 
                        WHEN close < (middle - %f * std) THEN ((middle - %f * std) - close) / close
                        WHEN close > (middle + %f * std) THEN (close - (middle + %f * std)) / close
                        ELSE 0
                    END as strength
                FROM bollinger
                WHERE days_count >= %d
                  AND (close < (middle - %f * std) OR close > (middle + %f * std))
                ORDER BY symbol, date
                """,
                        bbPeriod - 1, bbPeriod - 1, bbPeriod - 1,
                        instrumentsStr, fromDate, toDate,
                        bbK, bbK, bbK, bbK, bbK, bbK, bbPeriod,
                        bbK, bbK);
            }

            case "stochastic": {
                int kPeriod = getIntParam(oscParams, "k_period", 14);
                int dPeriod = getIntParam(oscParams, "d_period", 3);
                double oversold = getDoubleParam(oscParams, "oversold", 20.0);
                double overbought = getDoubleParam(oscParams, "overbought", 80.0);

                return String.format(Locale.US, """
                WITH stoch_k_calc AS (
                    SELECT 
                        symbol, date, close,
                        (close - min_low) / (max_high - min_low) * 100 as k,
                        COUNT(*) OVER (PARTITION BY symbol ORDER BY date ROWS BETWEEN %d PRECEDING AND CURRENT ROW) as k_count
                    FROM (
                        SELECT 
                            symbol, date, close,
                            min(low) OVER (PARTITION BY symbol ORDER BY date ROWS BETWEEN %d PRECEDING AND CURRENT ROW) as min_low,
                            max(high) OVER (PARTITION BY symbol ORDER BY date ROWS BETWEEN %d PRECEDING AND CURRENT ROW) as max_high
                        FROM daily_candles
                        WHERE symbol IN ('%s')
                          AND date >= '%s' AND date <= '%s'
                    )
                    WHERE max_high != min_low AND k_count >= %d
                ),
                stoch_d_calc AS (
                    SELECT 
                        symbol, date, k,
                        avg(k) OVER (PARTITION BY symbol ORDER BY date ROWS BETWEEN %d PRECEDING AND CURRENT ROW) as d,
                        lagInFrame(k, 1, 0) OVER (PARTITION BY symbol ORDER BY date) as prev_k,
                        lagInFrame(avg(k) OVER (PARTITION BY symbol ORDER BY date ROWS BETWEEN %d PRECEDING AND CURRENT ROW), 1, 0) OVER (PARTITION BY symbol ORDER BY date) as prev_d
                    FROM stoch_k_calc
                )
                SELECT 
                    symbol, date,
                    CASE 
                        WHEN k > d AND k < %f AND prev_k <= prev_d THEN 'BUY'
                        WHEN k < d AND k > %f AND prev_k >= prev_d THEN 'SELL'
                        ELSE 'NONE'
                    END as signal,
                    1.0 as strength
                FROM stoch_d_calc
                WHERE signal != 'NONE'
                ORDER BY symbol, date
                """,
                        kPeriod - 1, kPeriod - 1, kPeriod - 1,
                        instrumentsStr, fromDate, toDate, kPeriod,
                        dPeriod - 1, dPeriod - 1,
                        oversold, overbought);
            }

            case "ma_cross": {
                int fastPeriod = getIntParam(oscParams, "fast_period", 10);
                int slowPeriod = getIntParam(oscParams, "slow_period", 40);

                return String.format(Locale.US, """
                WITH ma_calc AS (
                    SELECT 
                        symbol, date,
                        avg(close) OVER (PARTITION BY symbol ORDER BY date ROWS BETWEEN %d PRECEDING AND CURRENT ROW) as ma_fast,
                        avg(close) OVER (PARTITION BY symbol ORDER BY date ROWS BETWEEN %d PRECEDING AND CURRENT ROW) as ma_slow,
                        lagInFrame(avg(close) OVER (PARTITION BY symbol ORDER BY date ROWS BETWEEN %d PRECEDING AND CURRENT ROW), 1, 0) OVER (PARTITION BY symbol ORDER BY date) as prev_ma_fast,
                        lagInFrame(avg(close) OVER (PARTITION BY symbol ORDER BY date ROWS BETWEEN %d PRECEDING AND CURRENT ROW), 1, 0) OVER (PARTITION BY symbol ORDER BY date) as prev_ma_slow,
                        COUNT(*) OVER (PARTITION BY symbol ORDER BY date ROWS BETWEEN %d PRECEDING AND CURRENT ROW) as fast_count,
                        COUNT(*) OVER (PARTITION BY symbol ORDER BY date ROWS BETWEEN %d PRECEDING AND CURRENT ROW) as slow_count
                    FROM daily_candles
                    WHERE symbol IN ('%s')
                      AND date >= '%s' AND date <= '%s'
                )
                SELECT 
                    symbol, date,
                    CASE 
                        WHEN ma_fast > ma_slow AND prev_ma_fast <= prev_ma_slow THEN 'BUY'
                        WHEN ma_fast < ma_slow AND prev_ma_fast >= prev_ma_slow THEN 'SELL'
                        ELSE 'NONE'
                    END as signal,
                    1.0 as strength
                FROM ma_calc
                WHERE fast_count >= %d AND slow_count >= %d
                  AND signal != 'NONE'
                ORDER BY symbol, date
                """,
                        fastPeriod - 1, slowPeriod - 1, fastPeriod - 1, slowPeriod - 1,
                        fastPeriod - 1, slowPeriod - 1,
                        instrumentsStr, fromDate, toDate, fastPeriod, slowPeriod);
            }

            case "turtle": {
                int entryPeriod = getIntParam(oscParams, "system1_entry", 20);

                return String.format(Locale.US, """
                WITH high_low AS (
                    SELECT 
                        symbol, date,
                        max(high) OVER (PARTITION BY symbol ORDER BY date ROWS BETWEEN %d PRECEDING AND 1 PRECEDING) as high_entry,
                        min(low) OVER (PARTITION BY symbol ORDER BY date ROWS BETWEEN %d PRECEDING AND 1 PRECEDING) as low_entry,
                        COUNT(*) OVER (PARTITION BY symbol ORDER BY date ROWS BETWEEN %d PRECEDING AND 1 PRECEDING) as days_count
                    FROM daily_candles
                    WHERE symbol IN ('%s')
                      AND date >= '%s' AND date <= '%s'
                )
                SELECT 
                    hl.symbol, hl.date,
                    CASE 
                        WHEN d.close > hl.high_entry THEN 'BUY'
                        WHEN d.close < hl.low_entry THEN 'SELL'
                        ELSE 'NONE'
                    END as signal,
                    CASE 
                        WHEN d.close > hl.high_entry THEN (d.close - hl.high_entry) / hl.high_entry
                        WHEN d.close < hl.low_entry THEN (hl.low_entry - d.close) / d.close
                        ELSE 0
                    END as strength
                FROM high_low hl
                JOIN daily_candles d ON hl.symbol = d.symbol AND hl.date = d.date
                WHERE hl.days_count >= %d
                  AND (d.close > hl.high_entry OR d.close < hl.low_entry)
                ORDER BY hl.symbol, hl.date
                """,
                        entryPeriod - 1, entryPeriod - 1, entryPeriod - 1,
                        instrumentsStr, fromDate, toDate, entryPeriod);
            }

            case "keltner": {
                int kcPeriod = getIntParam(oscParams, "kc_period", 20);
                double kcMultiplier = getDoubleParam(oscParams, "kc_multiplier", 1.5);
                int atrPeriod = getIntParam(oscParams, "atr_period", 20);

                return String.format(Locale.US, """
                WITH atr_calc AS (
                    SELECT 
                        symbol, date, close,
                        max(high) OVER w - min(low) OVER w as atr_raw,
                        avg(close) OVER (PARTITION BY symbol ORDER BY date ROWS BETWEEN %d PRECEDING AND CURRENT ROW) as middle,
                        COUNT(*) OVER (PARTITION BY symbol ORDER BY date ROWS BETWEEN %d PRECEDING AND CURRENT ROW) as kc_count,
                        COUNT(*) OVER (PARTITION BY symbol ORDER BY date ROWS BETWEEN %d PRECEDING AND CURRENT ROW) as atr_count
                    FROM daily_candles
                    WHERE symbol IN ('%s')
                      AND date >= '%s' AND date <= '%s'
                    WINDOW w AS (PARTITION BY symbol ORDER BY date ROWS BETWEEN %d PRECEDING AND CURRENT ROW)
                ),
                keltner_calc AS (
                    SELECT 
                        symbol, date, middle,
                        avg(atr_raw) OVER (PARTITION BY symbol ORDER BY date ROWS BETWEEN %d PRECEDING AND CURRENT ROW) as atr
                    FROM atr_calc
                    WHERE kc_count >= %d AND atr_count >= %d
                )
                SELECT 
                    symbol, date,
                    CASE 
                        WHEN close < (middle - %f * atr) THEN 'BUY'
                        WHEN close > (middle + %f * atr) THEN 'SELL'
                        ELSE 'NONE'
                    END as signal,
                    1.0 as strength
                FROM keltner_calc
                WHERE atr IS NOT NULL
                  AND (close < (middle - %f * atr) OR close > (middle + %f * atr))
                ORDER BY symbol, date
                """,
                        kcPeriod - 1, kcPeriod - 1, kcPeriod - 1, kcPeriod - 1,
                        instrumentsStr, fromDate, toDate, kcPeriod - 1,
                        atrPeriod - 1, kcPeriod, atrPeriod,
                        kcMultiplier, kcMultiplier, kcMultiplier, kcMultiplier);
            }

            case "adx": {
                int adxPeriod = getIntParam(oscParams, "adx_period", 14);
                double trendStrong = getDoubleParam(oscParams, "trend_strong", 25.0);

                return String.format(Locale.US, """
                WITH dm_calc AS (
                    SELECT 
                        symbol, date,
                        high - lagInFrame(high, 1, high) OVER (PARTITION BY symbol ORDER BY date) as plus_dm_raw,
                        lagInFrame(low, 1, low) OVER (PARTITION BY symbol ORDER BY date) - low as minus_dm_raw,
                        greatest(high - low, 
                                 abs(high - lagInFrame(close, 1, close) OVER (PARTITION BY symbol ORDER BY date)),
                                 abs(low - lagInFrame(close, 1, close) OVER (PARTITION BY symbol ORDER BY date))) as tr
                    FROM daily_candles
                    WHERE symbol IN ('%s')
                      AND date >= '%s' AND date <= '%s'
                ),
                smoothed AS (
                    SELECT 
                        symbol, date,
                        avg(if(plus_dm_raw > 0 AND plus_dm_raw > minus_dm_raw, plus_dm_raw, 0)) 
                            OVER (PARTITION BY symbol ORDER BY date ROWS BETWEEN %d PRECEDING AND CURRENT ROW) as smooth_plus,
                        avg(if(minus_dm_raw > 0 AND minus_dm_raw > plus_dm_raw, minus_dm_raw, 0)) 
                            OVER (PARTITION BY symbol ORDER BY date ROWS BETWEEN %d PRECEDING AND CURRENT ROW) as smooth_minus,
                        avg(tr) OVER (PARTITION BY symbol ORDER BY date ROWS BETWEEN %d PRECEDING AND CURRENT ROW) as smooth_tr,
                        COUNT(*) OVER (PARTITION BY symbol ORDER BY date ROWS BETWEEN %d PRECEDING AND CURRENT ROW) as days_count
                    FROM dm_calc
                ),
                di_calc AS (
                    SELECT 
                        symbol, date,
                        100 * smooth_plus / smooth_tr as plus_di,
                        100 * smooth_minus / smooth_tr as minus_di
                    FROM smoothed
                    WHERE smooth_tr > 0 AND days_count >= %d
                ),
                dx_calc AS (
                    SELECT 
                        symbol, date,
                        100 * abs(plus_di - minus_di) / (plus_di + minus_di) as dx
                    FROM di_calc
                ),
                adx_calc AS (
                    SELECT 
                        symbol, date,
                        avg(dx) OVER (PARTITION BY symbol ORDER BY date ROWS BETWEEN %d PRECEDING AND CURRENT ROW) as adx,
                        COUNT(*) OVER (PARTITION BY symbol ORDER BY date ROWS BETWEEN %d PRECEDING AND CURRENT ROW) as adx_count
                    FROM dx_calc
                )
                SELECT 
                    symbol, date,
                    CASE 
                        WHEN plus_di > minus_di AND adx > %f THEN 'BUY'
                        WHEN minus_di > plus_di AND adx > %f THEN 'SELL'
                        ELSE 'NONE'
                    END as signal,
                    adx / 100.0 as strength
                FROM adx_calc
                JOIN di_calc USING (symbol, date)
                WHERE adx_count >= %d
                  AND ((plus_di > minus_di AND adx > %f) OR (minus_di > plus_di AND adx > %f))
                ORDER BY symbol, date
                """,
                        instrumentsStr, fromDate, toDate,
                        adxPeriod - 1, adxPeriod - 1, adxPeriod - 1, adxPeriod - 1, adxPeriod,
                        adxPeriod - 1, adxPeriod - 1, adxPeriod,
                        trendStrong, trendStrong, adxPeriod, trendStrong, trendStrong);
            }

            case "ichimoku": {
                int tenkanPeriod = getIntParam(oscParams, "tenkan_period", 9);
                int kijunPeriod = getIntParam(oscParams, "kijun_period", 26);

                return String.format(Locale.US, """
                WITH ichimoku_calc AS (
                    SELECT 
                        symbol, date, close,
                        (max(high) OVER (PARTITION BY symbol ORDER BY date ROWS BETWEEN %d PRECEDING AND CURRENT ROW) +
                         min(low) OVER (PARTITION BY symbol ORDER BY date ROWS BETWEEN %d PRECEDING AND CURRENT ROW)) / 2 as tenkan,
                        (max(high) OVER (PARTITION BY symbol ORDER BY date ROWS BETWEEN %d PRECEDING AND CURRENT ROW) +
                         min(low) OVER (PARTITION BY symbol ORDER BY date ROWS BETWEEN %d PRECEDING AND CURRENT ROW)) / 2 as kijun,
                        COUNT(*) OVER (PARTITION BY symbol ORDER BY date ROWS BETWEEN %d PRECEDING AND CURRENT ROW) as tenkan_count,
                        COUNT(*) OVER (PARTITION BY symbol ORDER BY date ROWS BETWEEN %d PRECEDING AND CURRENT ROW) as kijun_count
                    FROM daily_candles
                    WHERE symbol IN ('%s')
                      AND date >= '%s' AND date <= '%s'
                )
                SELECT 
                    symbol, date,
                    CASE 
                        WHEN close > tenkan AND close > kijun AND tenkan > kijun THEN 'BUY'
                        WHEN close < tenkan AND close < kijun AND tenkan < kijun THEN 'SELL'
                        ELSE 'NONE'
                    END as signal,
                    CASE 
                        WHEN close > tenkan AND close > kijun THEN (close - greatest(tenkan, kijun)) / greatest(tenkan, kijun)
                        WHEN close < tenkan AND close < kijun THEN (least(tenkan, kijun) - close) / close
                        ELSE 0
                    END as strength
                FROM ichimoku_calc
                WHERE tenkan_count >= %d AND kijun_count >= %d
                  AND ((close > tenkan AND close > kijun AND tenkan > kijun) OR
                       (close < tenkan AND close < kijun AND tenkan < kijun))
                ORDER BY symbol, date
                """,
                        tenkanPeriod - 1, tenkanPeriod - 1,
                        kijunPeriod - 1, kijunPeriod - 1,
                        tenkanPeriod - 1, kijunPeriod - 1,
                        instrumentsStr, fromDate, toDate,
                        tenkanPeriod, kijunPeriod);
            }

            case "elliott": {
                // Elliott - возвращаем простой тренд с проверкой достаточности данных
                return String.format(Locale.US, """
                WITH price_trend AS (
                    SELECT 
                        symbol, date, close,
                        avg(close) OVER (PARTITION BY symbol ORDER BY date ROWS BETWEEN 19 PRECEDING AND CURRENT ROW) as ma20,
                        avg(close) OVER (PARTITION BY symbol ORDER BY date ROWS BETWEEN 4 PRECEDING AND CURRENT ROW) as ma5,
                        COUNT(*) OVER (PARTITION BY symbol ORDER BY date ROWS BETWEEN 19 PRECEDING AND CURRENT ROW) as ma20_count,
                        COUNT(*) OVER (PARTITION BY symbol ORDER BY date ROWS BETWEEN 4 PRECEDING AND CURRENT ROW) as ma5_count
                    FROM daily_candles
                    WHERE symbol IN ('%s')
                      AND date >= '%s' AND date <= '%s'
                )
                SELECT 
                    symbol, date,
                    CASE 
                        WHEN ma5 > ma20 AND prev_ma5 <= prev_ma20 AND ma5_count >= 5 AND ma20_count >= 20 THEN 'BUY'
                        WHEN ma5 < ma20 AND prev_ma5 >= prev_ma20 AND ma5_count >= 5 AND ma20_count >= 20 THEN 'SELL'
                        ELSE 'NONE'
                    END as signal,
                    1.0 as strength
                FROM (
                    SELECT 
                        symbol, date, ma5, ma20,
                        lagInFrame(ma5, 1, 0) OVER (PARTITION BY symbol ORDER BY date) as prev_ma5,
                        lagInFrame(ma20, 1, 0) OVER (PARTITION BY symbol ORDER BY date) as prev_ma20,
                        ma5_count, ma20_count
                    FROM price_trend
                )
                WHERE signal != 'NONE'
                ORDER BY symbol, date
                """, instrumentsStr, fromDate, toDate);
            }

            default:
                return String.format(Locale.US, """
                SELECT symbol, date, 'NONE' as signal, 0.0 as strength
                FROM daily_candles
                WHERE symbol IN ('%s') AND date >= '%s' AND date <= '%s'
                LIMIT 0
                """, instrumentsStr, fromDate, toDate);
        }
    }

    */
/**
     * Загружает минутные данные только для дней с сигналами
     *//*

    private Map<String, List<MEUniversal.MinuteCandle>> loadMinuteCandlesForSignals(
            Connection conn, Map<String, List<Signal>> signals,
            String fromDate, String toDate) throws SQLException {

        Map<String, List<MEUniversal.MinuteCandle>> minuteData = new LinkedHashMap<>();

        if (signals.isEmpty()) return minuteData;

        // Собираем все даты с сигналами по символам
        Map<String, Set<String>> symbolDates = new HashMap<>();
        for (Map.Entry<String, List<Signal>> entry : signals.entrySet()) {
            Set<String> dates = new HashSet<>();
            for (Signal s : entry.getValue()) {
                dates.add(s.getDate());
            }
            symbolDates.put(entry.getKey(), dates);
        }

        // Загружаем минуты только за эти даты
        for (Map.Entry<String, Set<String>> entry : symbolDates.entrySet()) {
            String symbol = entry.getKey();
            Set<String> dates = entry.getValue();

            if (dates.isEmpty()) continue;

            String datesStr = String.join("','", dates);
            String sql = String.format("""
                SELECT symbol, begin_time, close
                FROM minute_candles
                WHERE symbol = '%s'
                  AND toDate(begin_time) IN ('%s')
                ORDER BY begin_time
                """, symbol, datesStr);

            try (Statement stmt = conn.createStatement();
                 ResultSet rs = stmt.executeQuery(sql)) {

                List<MEUniversal.MinuteCandle> candles = new ArrayList<>();
                while (rs.next()) {
                    Timestamp beginTime = rs.getTimestamp("begin_time");
                    double close = rs.getDouble("close");
                    candles.add(new MEUniversal.MinuteCandle(symbol, close, beginTime.toLocalDateTime()));
                }
                if (!candles.isEmpty()) {
                    minuteData.put(symbol, candles);
                }
            }
        }

        return minuteData;
    }

    */
/**
     * Проверяет наличие колонки в ResultSet
     *//*

    private boolean hasColumn(ResultSet rs, String column) {
        try {
            rs.findColumn(column);
            return true;
        } catch (SQLException e) {
            return false;
        }
    }

    private int getIntParam(Map<String, Object> params, String key, int defaultValue) {
        if (params == null || !params.containsKey(key)) return defaultValue;
        Object value = params.get(key);
        if (value instanceof Number) return ((Number) value).intValue();
        try { return Integer.parseInt(value.toString()); } catch (NumberFormatException e) { return defaultValue; }
    }

    private double getDoubleParam(Map<String, Object> params, String key, double defaultValue) {
        if (params == null || !params.containsKey(key)) return defaultValue;
        Object value = params.get(key);
        if (value instanceof Number) return ((Number) value).doubleValue();
        try { return Double.parseDouble(value.toString()); } catch (NumberFormatException e) { return defaultValue; }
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

    @PreDestroy
    public void shutdown() {
        log.info("🛑 Завершение UniversOrchestrator...");
        log.info("✅ Сервис остановлен");
    }
    */
/**
     * Получить информацию о доступных символах
     *//*

    public List<String> getAvailableSymbols() throws SQLException {
        List<String> symbols = new ArrayList<>();
        String sql = "SELECT DISTINCT symbol FROM daily_candles ORDER BY symbol";

        try (Connection conn = getClickHouseConnection();
             Statement stmt = conn.createStatement();
             ResultSet rs = stmt.executeQuery(sql)) {
            while (rs.next()) {
                symbols.add(rs.getString("symbol"));
            }
        } catch (SQLException e) {
            log.error("Ошибка получения списка символов: {}", e.getMessage());
        } catch (Exception e) {
            log.error("Ошибка: {}", e.getMessage());
        }

        return symbols;
    }

    */
/**
     * Получить доступные даты для символа
     *//*

    public List<String> getAvailableDates(String symbol) throws SQLException {
        List<String> dates = new ArrayList<>();
        String sql = "SELECT DISTINCT date FROM daily_candles WHERE symbol = ? ORDER BY date";

        try (Connection conn = getClickHouseConnection();
             PreparedStatement stmt = conn.prepareStatement(sql)) {
            stmt.setString(1, symbol);
            ResultSet rs = stmt.executeQuery();
            while (rs.next()) {
                dates.add(rs.getString("date"));
            }
        } catch (SQLException e) {
            log.error("Ошибка получения дат: {}", e.getMessage());
        } catch (Exception e) {
            log.error("Ошибка: {}", e.getMessage());
        }

        return dates;
    }

}*/
