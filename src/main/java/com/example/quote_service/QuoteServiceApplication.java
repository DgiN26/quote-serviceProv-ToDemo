package com.example.quote_service;

import org.springframework.boot.SpringApplication;
import org.springframework.boot.autoconfigure.SpringBootApplication;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.ComponentScan;
import org.springframework.scheduling.annotation.EnableScheduling;
import org.springframework.web.client.RestTemplate;

@SpringBootApplication
@EnableScheduling
//@ComponentScan(basePackages = "com.example.quote_service")
public class QuoteServiceApplication {

    public static void main(String[] args) {
        SpringApplication.run(QuoteServiceApplication.class, args);
        System.out.println("========================================");
        System.out.println("🚀 Quote Service Started!");
        System.out.println("📊 Waiting for processing to complete...");
        System.out.println("⏳ DO NOT CLOSE THIS WINDOW");
        System.out.println("========================================");

        // Держим приложение живым пока работают Kafka Streams
        try {
            Thread.currentThread().join();
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
        }
    }

    @Bean
    public RestTemplate restTemplate() {
        return new RestTemplate();
    }
}