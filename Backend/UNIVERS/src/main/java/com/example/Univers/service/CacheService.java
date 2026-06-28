package com.example.Univers.service;

import com.fasterxml.jackson.core.type.TypeReference;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.databind.SerializationFeature;
import com.fasterxml.jackson.datatype.jsr310.JavaTimeModule;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.data.redis.core.RedisTemplate;
import org.springframework.stereotype.Service;

import java.util.List;
import java.util.Map;
import java.util.concurrent.TimeUnit;

@Service
public class CacheService {

    @Autowired
    private RedisTemplate<String, Object> redisTemplate;

    private final ObjectMapper objectMapper;

    public CacheService() {
        this.objectMapper = new ObjectMapper();
        this.objectMapper.registerModule(new JavaTimeModule());
        this.objectMapper.disable(SerializationFeature.WRITE_DATES_AS_TIMESTAMPS);
    }

    public void put(String key, Object value, long ttlSeconds) {
        if (value != null) {
            redisTemplate.opsForValue().set(key, value, ttlSeconds, TimeUnit.SECONDS);
            System.out.println("📦 CACHE PUT: " + key);
        }
    }

    @SuppressWarnings("unchecked")
    public <T> T get(String key, Class<T> clazz) {
        Object value = redisTemplate.opsForValue().get(key);
        if (value == null) {
            return null;
        }

        if (clazz.isInstance(value)) {
            return (T) value;
        }

        try {
            String json = objectMapper.writeValueAsString(value);
            return objectMapper.readValue(json, clazz);
        } catch (Exception e) {
            System.err.println("Failed to deserialize to " + clazz.getSimpleName() + ": " + e.getMessage());
            return null;
        }
    }

    // НОВЫЙ МЕТОД: поддержка TypeReference для сложных объектов
    @SuppressWarnings("unchecked")
    public <T> T get(String key, TypeReference<T> typeReference) {
        Object value = redisTemplate.opsForValue().get(key);
        if (value == null) {
            return null;
        }

        try {
            String json = objectMapper.writeValueAsString(value);
            return objectMapper.readValue(json, typeReference);
        } catch (Exception e) {
            System.err.println("Failed to deserialize with TypeReference: " + e.getMessage());
            return null;
        }
    }

    public boolean has(String key) {
        return Boolean.TRUE.equals(redisTemplate.hasKey(key));
    }

    public void evict(String key) {
        redisTemplate.delete(key);
    }

    public void evictByPattern(String pattern) {
        var keys = redisTemplate.keys(pattern);
        if (keys != null && !keys.isEmpty()) {
            redisTemplate.delete(keys);
        }
    }

    public String buildSignalKey(String strategyName, List<String> instruments, String fromDate, String toDate, Map<String, Object> params) {
        return String.format("signals:%s:%s:%s:%s:%s",
                strategyName,
                String.join(",", instruments),
                fromDate, toDate,
                String.valueOf(params.hashCode()));
    }

    public String buildMinuteDataKey(List<String> instruments, String fromDate, String toDate) {
        return String.format("minute-data:%s:%s:%s",
                String.join(",", instruments),
                fromDate, toDate);
    }
}