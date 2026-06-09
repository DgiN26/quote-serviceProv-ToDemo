package com.example.Univers.service;

import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.data.redis.core.RedisTemplate;
import org.springframework.stereotype.Service;

@Service
public class RedisPublisher {

    @Autowired
    private RedisTemplate<String, Object> redisTemplate;

    public void publish(String channel, Object message) {
        redisTemplate.convertAndSend(channel, message);
        System.out.println("📡 Published to " + channel);
    }

    public void publishSignals(Object signals) {
        publish("signals", signals);
    }

    public void publishResults(Object results) {
        publish("results", results);
    }

    public void publishEvents(Object events) {
        publish("events", events);
    }
}