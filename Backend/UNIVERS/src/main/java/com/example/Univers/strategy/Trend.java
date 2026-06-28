package com.example.Univers.logick;

import com.example.Univers.config.ClickHouseConfig;
import com.example.Univers.service.CacheService;
import com.example.Univers.service.DataLoadService;
import com.example.Univers.strategy.Strategy;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.stereotype.Component;

import java.sql.Connection;
import java.sql.PreparedStatement;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.util.Collections;
import java.util.LinkedHashMap;
import java.util.Map;

@Component
public class Trend {

    @Autowired
    private ClickHouseConfig clickHouseConfig;

    @Autowired(required = false)
    private CacheService cacheService;

    public Map<String, Map<String, String>> calculate(
            Map<String, DataLoadService.DailyHistory> allData,
            Strategy strategy,
            Map<String, Object> params,
            Connection conn,
            String fromDate,
            String toDate
    ) {
        // 1. Кеш
        String cacheKey = "trend:" + strategy.getName() + ":" + params.hashCode();
        if (cacheService != null) {
            Map<String, Map<String, String>> cached = cacheService.get(cacheKey, Map.class);
            if (cached != null) {
                System.out.println("📦 Trend cache HIT: " + cacheKey);
                return cached;
            }
        }

        // 2. Нужен ли Trend?
        if (!strategy.isTrendRequired()) {
            return Collections.emptyMap();
        }

        // 3. Исполняем
        Map<String, Map<String, String>> result;

        String sql = strategy.getTrendSQL(params);
        if (sql != null && !sql.isEmpty()) {
            result = executeSQL(conn, sql, fromDate, toDate);
        } else {
            result = strategy.calculateTrendJava(allData, params);
        }

        // 4. Кешируем
        if (cacheService != null && result != null && !result.isEmpty()) {
            cacheService.put(cacheKey, result, 3600);
            System.out.println("📦 Trend cache MISS, saved: " + cacheKey);
        }

        return result != null ? result : Collections.emptyMap();
    }

    private Map<String, Map<String, String>> executeSQL(Connection conn, String sql, String fromDate, String toDate) {
        Map<String, Map<String, String>> result = new LinkedHashMap<>();

        // Заменяем плейсхолдеры ? на реальные даты
        String finalSql = sql.replace("?", "'" + fromDate + "'").replace("?", "'" + toDate + "'");

        try (PreparedStatement stmt = conn.prepareStatement(finalSql);
             ResultSet rs = stmt.executeQuery()) {

            while (rs.next()) {
                String symbol = rs.getString("symbol");
                String date = rs.getString("date");
                String trend = rs.getString("trend");

                result.computeIfAbsent(symbol, k -> new LinkedHashMap<>()).put(date, trend);
            }

        } catch (SQLException e) {
            System.err.println("❌ Trend SQL error: " + e.getMessage());
            return Collections.emptyMap();
        }

        return result;
    }
}