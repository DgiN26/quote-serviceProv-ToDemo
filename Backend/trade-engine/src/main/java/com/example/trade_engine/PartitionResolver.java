package com.example.trade_engine;

import org.apache.kafka.common.utils.Utils;
import java.util.*;

/**
 * Определяет номер партиции Kafka для инструмента по его символу.
 * Использует алгоритм Kafka DefaultPartitioner: murmur2 + toPositive.
 */
public class PartitionResolver {

    private final int totalPartitions;

    public PartitionResolver(int totalPartitions) {
        this.totalPartitions = totalPartitions;
    }

    public int resolve(String symbol) {
        int hash = Utils.murmur2(symbol.getBytes());
        return Utils.toPositive(hash) % totalPartitions;
    }

    public Set<Integer> resolveAll(List<String> symbols) {
        Set<Integer> partitions = new HashSet<>();
        for (String symbol : symbols) {
            partitions.add(resolve(symbol));
        }
        return partitions;
    }

    public Map<String, Integer> resolveWithMapping(List<String> symbols) {
        Map<String, Integer> mapping = new HashMap<>();
        for (String symbol : symbols) {
            mapping.put(symbol, resolve(symbol));
        }
        return mapping;
    }
}