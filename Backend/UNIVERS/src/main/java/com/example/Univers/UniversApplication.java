package com.example.Univers;

import com.example.Univers.logging.Logger;
import org.springframework.boot.SpringApplication;
import org.springframework.boot.autoconfigure.SpringBootApplication;

@SpringBootApplication
public class UniversApplication {

    private static final Logger log = Logger.getLogger(UniversApplication.class);

    public static void main(String[] args) {
        SpringApplication.run(UniversApplication.class, args);

        log.info("");
        log.separator();
        log.info("🚀 UNIVERS Strategy Microservice Started!");
        log.info("📊 ClickHouse version (no Kafka)");
        log.info("🎯 Available strategies: 10");
        log.info("   1. stochastic      6. ma_cross");
        log.info("   2. rsi             7. elliott");
        log.info("   3. macd            8. adx");
        log.info("   4. bollinger       9. ichimoku");
        log.info("   5. keltner         10. turtle");
        log.info("📡 REST API: POST /api/univers/calculate");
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