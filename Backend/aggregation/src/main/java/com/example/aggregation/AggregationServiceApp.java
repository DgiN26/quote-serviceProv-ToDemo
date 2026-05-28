package com.example.aggregation;

import org.springframework.boot.SpringApplication;
import org.springframework.boot.autoconfigure.SpringBootApplication;
import org.springframework.boot.context.event.ApplicationReadyEvent;
import org.springframework.context.event.EventListener;

@SpringBootApplication
public class AggregationServiceApp {

    private HourlyAggregator hourlyAggregator;
    private DailyAggregator dailyAggregator;

    public static void main(String[] args) {
        SpringApplication.run(AggregationServiceApp.class, args);
    }

    @EventListener(ApplicationReadyEvent.class)
    public void start() {
        String kafka = System.getenv().getOrDefault("KAFKA_BOOTSTRAP_SERVERS", "kafka:29092");

        hourlyAggregator = new HourlyAggregator(kafka);
        dailyAggregator = new DailyAggregator(kafka);

        dailyAggregator.start();
        hourlyAggregator.start();

        System.out.println("✅ Aggregation Service готов. Читаю market.minutes ...");

        Runtime.getRuntime().addShutdownHook(new Thread(() -> {
            hourlyAggregator.stop();
            dailyAggregator.stop();
        }));
    }
}