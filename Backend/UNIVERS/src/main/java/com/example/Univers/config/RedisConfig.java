package com.example.Univers.config;

import com.example.Univers.service.RedisTaskListener;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.databind.SerializationFeature;
import com.fasterxml.jackson.datatype.jsr310.JavaTimeModule;
import jakarta.annotation.PreDestroy;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import org.springframework.data.redis.cache.RedisCacheConfiguration;
import org.springframework.data.redis.cache.RedisCacheManager;
import org.springframework.data.redis.connection.RedisStandaloneConfiguration;
import org.springframework.data.redis.connection.lettuce.LettuceConnectionFactory;
import org.springframework.data.redis.core.RedisTemplate;
import org.springframework.data.redis.listener.ChannelTopic;
import org.springframework.data.redis.listener.RedisMessageListenerContainer;
import org.springframework.data.redis.listener.adapter.MessageListenerAdapter;
import org.springframework.data.redis.serializer.GenericJackson2JsonRedisSerializer;
import org.springframework.data.redis.serializer.Jackson2JsonRedisSerializer;
import org.springframework.data.redis.serializer.RedisSerializationContext;
import org.springframework.data.redis.serializer.StringRedisSerializer;
import com.example.Univers.logging.Logger;
import com.example.Univers.service.RedisTaskListener;

import java.time.Duration;
import java.util.HashMap;
import java.util.Map;


@Configuration
public class RedisConfig {

    private final Logger log = Logger.getLogger(RedisConfig.class);

    @Value("${spring.data.redis.host:localhost}")
    private String redisHost;

    @Value("${spring.data.redis.port:6379}")
    private int redisPort;

    @Value("${spring.data.redis.password:}")
    private String redisPassword;

    @Value("${redis.cache.ttl.signals:3600}")
    private long signalsTtl;

    @Value("${redis.cache.ttl.minute-data:7200}")
    private long minuteDataTtl;

    @Value("${redis.cache.ttl.results:86400}")
    private long resultsTtl;

    @Bean
    public LettuceConnectionFactory redisConnectionFactory() {
        RedisStandaloneConfiguration config = new RedisStandaloneConfiguration(redisHost, redisPort);
        if (redisPassword != null && !redisPassword.isEmpty()) {
            config.setPassword(redisPassword);
        }
        return new LettuceConnectionFactory(config);
    }

    @Bean
    public ObjectMapper redisObjectMapper() {
        ObjectMapper mapper = new ObjectMapper();
        mapper.registerModule(new JavaTimeModule());
        mapper.disable(SerializationFeature.WRITE_DATES_AS_TIMESTAMPS);
        return mapper;
    }

    @Bean
    public RedisTemplate<String, Object> redisTemplate() {
        RedisTemplate<String, Object> template = new RedisTemplate<>();
        template.setConnectionFactory(redisConnectionFactory());
        template.setKeySerializer(new StringRedisSerializer());

        // ВАЖНО: используем GenericJackson2JsonRedisSerializer вместо Jackson2JsonRedisSerializer
        GenericJackson2JsonRedisSerializer serializer = new GenericJackson2JsonRedisSerializer(redisObjectMapper());

        template.setValueSerializer(serializer);
        template.setHashValueSerializer(serializer);
        template.setHashKeySerializer(new StringRedisSerializer());

        template.afterPropertiesSet();
        return template;
    }

    @Bean
    public RedisCacheManager cacheManager() {
        GenericJackson2JsonRedisSerializer serializer = new GenericJackson2JsonRedisSerializer(redisObjectMapper());

        RedisCacheConfiguration defaultConfig = RedisCacheConfiguration.defaultCacheConfig()
                .entryTtl(Duration.ofSeconds(3600))
                .serializeKeysWith(RedisSerializationContext.SerializationPair.fromSerializer(new StringRedisSerializer()))
                .serializeValuesWith(RedisSerializationContext.SerializationPair.fromSerializer(serializer));

        Map<String, RedisCacheConfiguration> cacheConfigurations = new HashMap<>();

        cacheConfigurations.put("signals", RedisCacheConfiguration.defaultCacheConfig()
                .entryTtl(Duration.ofSeconds(signalsTtl))
                .serializeKeysWith(RedisSerializationContext.SerializationPair.fromSerializer(new StringRedisSerializer()))
                .serializeValuesWith(RedisSerializationContext.SerializationPair.fromSerializer(serializer)));

        cacheConfigurations.put("minute-data", RedisCacheConfiguration.defaultCacheConfig()
                .entryTtl(Duration.ofSeconds(minuteDataTtl))
                .serializeKeysWith(RedisSerializationContext.SerializationPair.fromSerializer(new StringRedisSerializer()))
                .serializeValuesWith(RedisSerializationContext.SerializationPair.fromSerializer(serializer)));

        cacheConfigurations.put("results", RedisCacheConfiguration.defaultCacheConfig()
                .entryTtl(Duration.ofSeconds(resultsTtl))
                .serializeKeysWith(RedisSerializationContext.SerializationPair.fromSerializer(new StringRedisSerializer()))
                .serializeValuesWith(RedisSerializationContext.SerializationPair.fromSerializer(serializer)));

        return RedisCacheManager.builder(redisConnectionFactory())
                .cacheDefaults(defaultConfig)
                .withInitialCacheConfigurations(cacheConfigurations)
                .build();
    }

    // ========== PUB/SUB (НОВОЕ, КОНФЛИКТОВ НЕТ) ==========

    @Bean
    public RedisMessageListenerContainer redisContainer(
            MessageListenerAdapter taskListenerAdapter,
            MessageListenerAdapter messageListener) {

        RedisMessageListenerContainer container = new RedisMessageListenerContainer();
        container.setConnectionFactory(redisConnectionFactory());

        // Для задач (tasks)
        container.addMessageListener(taskListenerAdapter, tasksTopic());

        // Для сигналов, результатов, событий (опционально)
        container.addMessageListener(messageListener, signalsTopic());
        container.addMessageListener(messageListener, resultsTopic());
        container.addMessageListener(messageListener, eventsTopic());

        return container;
    }

    @Bean
    public MessageListenerAdapter messageListener(RedisSubscriber subscriber) {
        return new MessageListenerAdapter(subscriber);
    }

    @Bean
    public ChannelTopic signalsTopic() {
        return new ChannelTopic("signals");
    }

    @Bean
    public ChannelTopic eventsTopic() {
        return new ChannelTopic("events");
    }

    @Bean
    public ChannelTopic tasksTopic() {
        return new ChannelTopic("tasks");
    }

    @Bean
    public ChannelTopic resultsTopic() {
        return new ChannelTopic("results");
    }

    @Bean
    public MessageListenerAdapter taskListenerAdapter(RedisTaskListener taskListener) {
        return new MessageListenerAdapter(taskListener);
    }

    @PreDestroy
    public void cleanup() {
        log.info("🧹 Closing Redis connections...");
        LettuceConnectionFactory factory = redisConnectionFactory();
        if (factory != null) {
            factory.destroy();
            log.info("   ✅ Redis connection factory closed");
        }
    }
}