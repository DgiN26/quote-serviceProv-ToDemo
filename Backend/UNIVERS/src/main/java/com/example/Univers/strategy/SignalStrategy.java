package com.example.Univers.strategy;

import java.util.List;
import java.util.Map;

public interface SignalStrategy {
    String getName();
    String buildQuery(List<String> instruments, String fromDate, String toDate, Map<String, Object> params);
    Map<String, Object> parseParams(Map<String, Object> oscParams, Map<String, Object> trendParams, Map<String, Object> lcParams);
    int getMinDataDays();
}