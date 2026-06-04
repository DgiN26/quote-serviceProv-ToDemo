package com.example.Univers.strategy;

import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.stereotype.Component;
import jakarta.annotation.PostConstruct;
import java.util.HashMap;
import java.util.List;
import java.util.Map;

@Component
public class SignalStrategyFactory {

    private final Map<String, SignalStrategy> strategies = new HashMap<>();

    @Autowired
    private List<SignalStrategy> strategyList;

    @PostConstruct
    public void init() {
        for (SignalStrategy strategy : strategyList) {
            strategies.put(strategy.getName(), strategy);
        }
    }

    public SignalStrategy getStrategy(String name) {
        SignalStrategy strategy = strategies.get(name.toLowerCase());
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