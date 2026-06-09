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

                // ========== ТОЛЬКО ОСНОВНЫЕ ПОЛЯ ==========
                signal.setSymbol(rs.getString("symbol"));
                signal.setDate(rs.getString("date"));
                signal.setSignalType(rs.getString("signal"));
                signal.setStrength(getDoubleSafe(rs, "strength"));

                // ========== СПЕЦИФИЧНЫЕ ПОЛЯ ЧИТАЕМ, ТОЛЬКО ЕСЛИ ОНИ ЕСТЬ ==========
                // RSI
                try { signal.setRsi(rs.getDouble("rsi")); } catch (SQLException ignored) {}
                try { signal.setZone(rs.getString("zone")); } catch (SQLException ignored) {}

                // MACD
                try { signal.setMacdLine(rs.getDouble("macd_line")); } catch (SQLException ignored) {}
                try { signal.setSignalLine(rs.getDouble("signal_line")); } catch (SQLException ignored) {}
                try { signal.setHistogram(rs.getDouble("histogram")); } catch (SQLException ignored) {}

                // Bollinger
                try { signal.setUpperBand(rs.getDouble("upper_band")); } catch (SQLException ignored) {}
                try { signal.setMiddleBand(rs.getDouble("middle_band")); } catch (SQLException ignored) {}
                try { signal.setLowerBand(rs.getDouble("lower_band")); } catch (SQLException ignored) {}

                // Stochastic
                try { signal.setSlowK(rs.getDouble("slow_k")); } catch (SQLException ignored) {}
                try { signal.setSlowD(rs.getDouble("slow_d")); } catch (SQLException ignored) {}
                try { signal.setCrossType(rs.getString("cross_type")); } catch (SQLException ignored) {}

                // MA Cross
                try { signal.setMaFast(rs.getDouble("ma_fast")); } catch (SQLException ignored) {}
                try { signal.setMaSlow(rs.getDouble("ma_slow")); } catch (SQLException ignored) {}

                // ADX
                try { signal.setAdx(rs.getDouble("adx")); } catch (SQLException ignored) {}
                try { signal.setDirection(rs.getString("direction")); } catch (SQLException ignored) {}

                signals.computeIfAbsent(signal.getSymbol(), k -> new ArrayList<>()).add(signal);
            }
        }

        return signals;
    }

    // ВСПОМОГАТЕЛЬНЫЕ МЕТОДЫ (добавить в конец класса)
    private double getDoubleSafe(ResultSet rs, String column) {
        try {
            return rs.getDouble(column);
        } catch (SQLException e) {
            return 0.0;
        }
    }

    private String getStringSafe(ResultSet rs, String column) {
        try {
            return rs.getString(column);
        } catch (SQLException e) {
            return null;
        }
    }
}