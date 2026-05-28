package com.example.Stochastic;

import com.example.Stochastic.logging.Logger;
import org.springframework.boot.SpringApplication;
import org.springframework.boot.autoconfigure.SpringBootApplication;

@SpringBootApplication
public class StochasticApplication {

    private static final Logger log = Logger.getLogger(StochasticApplication.class);

    public static void main(String[] args) {
        SpringApplication.run(StochasticApplication.class, args);

        log.info("");
        log.separator();
        log.info("🚀 Stochastic Strategy Microservice Started!");
        log.info("📋 Listening for ZapuskStrategiy...");
        log.info("🎯 Strategy: Stohastik");
        log.info("⏳ DO NOT CLOSE THIS WINDOW");
        log.separator();

        // Держим приложение живым
        try {
            Thread.currentThread().join();
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
        }
    }
}