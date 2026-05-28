package NeApiGateWay;

import NeApiGateWay.logging.Logger;
import org.springframework.boot.SpringApplication;
import org.springframework.boot.autoconfigure.SpringBootApplication;

@SpringBootApplication
public class NeApiGateWayApplication {

    private static final Logger log = Logger.getLogger(NeApiGateWayApplication.class);

    public static void main(String[] args) {
        SpringApplication.run(NeApiGateWayApplication.class, args);

        log.info("");
        log.separator();
        log.info("🚀 NeApiGateWay Application Started!");
        log.info("📂 Ожидание файла запроса (json.json)...");
        log.info("⏳ НЕ ЗАКРЫВАЙТЕ ЭТО ОКНО");
        log.separator();

        // Держим приложение живым
        try {
            Thread.currentThread().join();
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
        }
    }
}