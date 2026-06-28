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
import java.sql.ResultSetMetaData;
import java.sql.SQLException;
import java.util.Collections;
import java.util.LinkedHashMap;
import java.util.Map;

@Component
public class Oscelytor {

    @Autowired
    private ClickHouseConfig clickHouseConfig;

    @Autowired(required = false)
    private CacheService cacheService;

    public Map<String, Map<String, Map<String, Object>>> calculate(
            Map<String, DataLoadService.DailyHistory> allData,
            Strategy strategy,
            Map<String, Object> params,
            Connection conn,
            String fromDate,
            String toDate
    ) {
        // 1. Проверяем кеш
        String cacheKey = "osc:" + strategy.getName() + ":" + params.hashCode();
        if (cacheService != null) {
            Map<String, Map<String, Map<String, Object>>> cached = cacheService.get(cacheKey, Map.class);
            if (cached != null) {
                System.out.println("📦 Oscelytor cache HIT: " + cacheKey);
                return cached;
            }
        }

        // 2. Спрашиваем стратегию: нужен ли Oscelytor?
        if (!strategy.isOscelytorRequired()) {
            return Collections.emptyMap();
        }

        // 3. Исполняем то, что дала стратегия
        Map<String, Map<String, Map<String, Object>>> result;

        String sql = strategy.getOscelytorSQL(params);
        if (sql != null && !sql.isEmpty()) {
            // SQL — выполняем в ClickHouse
            result = executeSQL(conn, sql, fromDate, toDate);
        } else {
            // Java — вызываем метод стратегии
            result = strategy.calculateOscelytorJava(allData, params);
        }

        // 4. Сохраняем в кеш
        if (cacheService != null && result != null && !result.isEmpty()) {
            cacheService.put(cacheKey, result, 3600);
            System.out.println("📦 Oscelytor cache MISS, saved: " + cacheKey);
        }

        return result != null ? result : Collections.emptyMap();
    }

    private Map<String, Map<String, Map<String, Object>>> executeSQL(Connection conn, String sql, String fromDate, String toDate) {
        Map<String, Map<String, Map<String, Object>>> result = new LinkedHashMap<>();

        // Заменяем плейсхолдеры ? на реальные даты
        String finalSql = sql.replace("?", "'" + fromDate + "'").replace("?", "'" + toDate + "'");

        try (PreparedStatement stmt = conn.prepareStatement(finalSql);
             ResultSet rs = stmt.executeQuery()) {

            ResultSetMetaData meta = rs.getMetaData();
            int columnCount = meta.getColumnCount();

            while (rs.next()) {
                String symbol = rs.getString("symbol");
                String date = rs.getString("date");

                Map<String, Object> values = new LinkedHashMap<>();
                for (int i = 1; i <= columnCount; i++) {
                    String columnName = meta.getColumnName(i);
                    if (!"symbol".equalsIgnoreCase(columnName) && !"date".equalsIgnoreCase(columnName)) {
                        Object value = rs.getObject(i);
                        values.put(columnName, value);
                    }
                }

                result.computeIfAbsent(symbol, k -> new LinkedHashMap<>()).put(date, values);
            }

        } catch (SQLException e) {
            System.err.println("❌ Oscelytor SQL error: " + e.getMessage());
            return Collections.emptyMap();
        }

        return result;
    }
}