package com.example.Univers.strategy;

import com.example.Univers.service.DataLoadService;

import java.util.Collections;
import java.util.Map;

public interface Strategy {

    String getName();

    // ==================== OSCELYTOR ====================
    default boolean isOscelytorRequired() { return false; }

    default String getOscelytorSQL(Map<String, Object> params) {
        return null; // полный SQL-запрос
    }

    default Map<String, Map<String, Map<String, Object>>> calculateOscelytorJava(
            Map<String, DataLoadService.DailyHistory> allData,
            Map<String, Object> params
    ) {
        return Collections.emptyMap(); // полная Java-логика
    }

    // ==================== TREND ====================
    default boolean isTrendRequired() { return false; }

    default String getTrendSQL(Map<String, Object> params) {
        return null; // полный SQL-запрос
    }

    default Map<String, Map<String, String>> calculateTrendJava(
            Map<String, DataLoadService.DailyHistory> allData,
            Map<String, Object> params
    ) {
        return Collections.emptyMap(); // полная Java-логика
    }

    // ==================== LC (всегда Java) ====================
    Map<String, Map<String, Map<String, Object>>> calculateLC(
            Map<String, DataLoadService.DailyHistory> allData,
            Map<String, Map<String, Map<String, Object>>> oscResult,
            Map<String, Map<String, String>> trendResult,
            Map<String, Object> params
    );
}