package com.example.Univers.logick.strategii;

import java.util.List;
import java.util.Map;

public interface Strategy {
    String getName();
    Map<String, Object> calculateOscelytor(List<Double> highs, List<Double> lows, List<Double> closes, Map<String, Object> params);
    String calculateTrend(List<Double> closes, Map<String, Object> params);
    Map<String, Object> calculateLC(List<Double> highs, List<Double> lows, List<Double> closes, Map<String, Object> oscResult, String trend, Map<String, Object> params);
}