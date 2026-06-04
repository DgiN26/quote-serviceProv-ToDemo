package com.example.Univers.service;

import com.example.Univers.model.Signal;
import com.example.Univers.strategy.SignalStrategy;
import com.example.Univers.strategy.SignalStrategyFactory;
import com.fasterxml.jackson.core.type.TypeReference;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.scheduling.annotation.Async;
import org.springframework.scheduling.annotation.EnableAsync;
import org.springframework.stereotype.Service;

import java.sql.*;
import java.util.*;
import java.util.concurrent.CompletableFuture;

@Service
@EnableAsync
public class SignalService {

    @Autowired
    private SignalStrategyFactory strategyFactory;

    @Autowired
    private CacheService cacheService;

    @Value("${redis.cache.enabled:true}")
    private boolean cacheEnabled;

    @Value("${redis.cache.ttl.signals:3600}")
    private long signalsTtl;

    @Async
    public CompletableFuture<Map<String, List<Signal>>> getSignalsAsync(
            Connection conn, String strategyName,
            Map<String, Object> oscParams,
            Map<String, Object> trendParams,
            Map<String, Object> lcParams,
            List<String> instruments,
            String fromDate, String toDate) throws SQLException {

        return CompletableFuture.completedFuture(
                getSignals(conn, strategyName, oscParams, trendParams, lcParams, instruments, fromDate, toDate)
        );
    }

    public Map<String, List<Signal>> getSignals(
            Connection conn, String strategyName,
            Map<String, Object> oscParams,
            Map<String, Object> trendParams,
            Map<String, Object> lcParams,
            List<String> instruments,
            String fromDate, String toDate) throws SQLException {

        SignalStrategy strategy = strategyFactory.getStrategy(strategyName);
        Map<String, Object> params = strategy.parseParams(oscParams, trendParams, lcParams);

        // Формируем ключ для кеша
        String cacheKey = cacheService.buildSignalKey(strategyName, instruments, fromDate, toDate, params);

        // Проверяем кеш
        if (cacheEnabled) {
            Map<String, List<Signal>> cached = cacheService.get(cacheKey,
                    new TypeReference<Map<String, List<Signal>>>() {});
            if (cached != null) {
                System.out.println("📦 Cache HIT for: " + cacheKey);
                return cached;
            }
        }

        System.out.println("📦 Cache MISS for: " + cacheKey + " - executing query");

        // Выполняем запрос
        String sql = strategy.buildQuery(instruments, fromDate, toDate, params);
        Map<String, List<Signal>> signals = executeQuery(conn, sql);

        // Сохраняем в кеш
        if (cacheEnabled && signals != null && !signals.isEmpty()) {
            System.out.println("📦 SAVING TO CACHE: key=" + cacheKey + ", size=" + signals.size());
            cacheService.put(cacheKey, signals, signalsTtl);
            System.out.println("📦 SAVED TO CACHE");
        } else {
            System.out.println("⚠️ NOT SAVING TO CACHE: cacheEnabled=" + cacheEnabled +
                    ", signals null=" + (signals == null) +
                    ", signals empty=" + (signals != null && signals.isEmpty()));
        }

        return signals;
    }

    private Map<String, List<Signal>> executeQuery(Connection conn, String sql) throws SQLException {
        Map<String, List<Signal>> signals = new LinkedHashMap<>();

        try (Statement stmt = conn.createStatement();
             ResultSet rs = stmt.executeQuery(sql)) {

            while (rs.next()) {
                Signal signal = new Signal();
                signal.setSymbol(rs.getString("symbol"));
                signal.setDate(rs.getString("date"));
                signal.setSignalType(rs.getString("signal"));
                signal.setStrength(getDoubleSafe(rs, "strength"));

                // RSI
                signal.setRsi(getDoubleSafe(rs, "rsi"));
                signal.setZone(getStringSafe(rs, "zone"));

                // MACD
                signal.setMacdLine(getDoubleSafe(rs, "macd_line"));
                signal.setSignalLine(getDoubleSafe(rs, "signal_line"));
                signal.setHistogram(getDoubleSafe(rs, "histogram"));

                // Bollinger
                signal.setUpperBand(getDoubleSafe(rs, "upper_band"));
                signal.setMiddleBand(getDoubleSafe(rs, "middle_band"));
                signal.setLowerBand(getDoubleSafe(rs, "lower_band"));

                signals.computeIfAbsent(signal.getSymbol(), k -> new ArrayList<>()).add(signal);
            }
        }

        return signals;
    }

    private double getDoubleSafe(ResultSet rs, String column) {
        try { return rs.getDouble(column); } catch (SQLException e) { return 0.0; }
    }

    private String getStringSafe(ResultSet rs, String column) {
        try { return rs.getString(column); } catch (SQLException e) { return null; }
    }
}