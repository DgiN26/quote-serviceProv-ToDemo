package com.example.Univers.strategy;

import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.stereotype.Component;
import jakarta.annotation.PostConstruct;

import java.util.HashMap;
import java.util.List;
import java.util.Map;

@Component
public class StrategyFactory {

    private final Map<String, Strategy> strategies = new HashMap<>();

    @Autowired
    private List<Strategy> strategyList;

    @PostConstruct
    public void init() {
        for (Strategy strategy : strategyList) {
            strategies.put(strategy.getName(), strategy);
        }
        System.out.println("✅ StrategyFactory: зарегистрировано " + strategies.size() + " стратегий");
    }

    public Strategy getStrategy(String name) {
        Strategy strategy = strategies.get(name.toLowerCase());
        if (strategy == null) {
            throw new IllegalArgumentException("Unknown strategy: " + name);
        }
        return strategy;
    }

    public boolean hasStrategy(String name) {
        return strategies.containsKey(name.toLowerCase());
    }

    public List<String> getAllStrategyNames() {
        return List.copyOf(strategies.keySet());
    }
}