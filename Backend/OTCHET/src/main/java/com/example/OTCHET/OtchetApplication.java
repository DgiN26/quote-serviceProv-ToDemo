package com.example.OTCHET;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.boot.SpringApplication;
import org.springframework.boot.autoconfigure.SpringBootApplication;

@SpringBootApplication
public class OtchetApplication {

    private static final Logger log = LoggerFactory.getLogger(OtchetApplication.class);

    public static void main(String[] args) {
        SpringApplication.run(OtchetApplication.class, args);

        log.info("");
        log.info("=".repeat(60));
        log.info("📊 OTCHET Microservice Started!");
        log.info("🔌 WebSocket: ws://localhost:8097/ws/{{userId}}?strategy=macd");
        log.info("📡 Kafka: listening to *_otchet_* topics");
        log.info("⏱️  Push interval: 2 minutes = 1 trading day");
        log.info("=".repeat(60));
    }
}
