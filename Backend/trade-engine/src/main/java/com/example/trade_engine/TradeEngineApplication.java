package com.example.trade_engine;

import org.springframework.boot.SpringApplication;
import org.springframework.boot.autoconfigure.SpringBootApplication;
import org.springframework.boot.context.event.ApplicationReadyEvent;
import org.springframework.context.event.EventListener;

@SpringBootApplication
public class TradeEngineApplication {

	private OrderConsumer orderConsumer;

	public static void main(String[] args) {
		SpringApplication.run(TradeEngineApplication.class, args);
	}

	@EventListener(ApplicationReadyEvent.class)
	public void start() {
		String kafka = System.getenv().getOrDefault("KAFKA_BOOTSTRAP_SERVERS", "kafka:9092");
		int partitions = Integer.parseInt(System.getenv().getOrDefault("KAFKA_PARTITIONS", "600"));

		orderConsumer = new OrderConsumer(kafka, "market.raw.quotes", partitions);
		orderConsumer.start();

		Runtime.getRuntime().addShutdownHook(new Thread(() -> {
			if (orderConsumer != null) orderConsumer.stop();
		}));

		System.out.println("✅ Trade Engine готов. Ожидание заказов в market.orders...");
	}
}