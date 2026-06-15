package com.example.Ingestion;

import org.springframework.boot.SpringApplication;
import org.springframework.boot.autoconfigure.SpringBootApplication;
import org.springframework.boot.CommandLineRunner;
import org.springframework.beans.factory.annotation.Autowired;

@SpringBootApplication
public class IngestionApplication implements CommandLineRunner {

	@Autowired
	private DumpLoader dumpLoader;

	public static void main(String[] args) {
		SpringApplication.run(IngestionApplication.class, args);
	}

	@Override
	public void run(String... args) throws Exception {
		System.out.println("=== STARTING DATA INGESTION ===");

		try {
			dumpLoader.loadAll();
			System.out.println("=== DATA INGESTION COMPLETED ===");
		} catch (Exception e) {
			System.err.println("=== DATA INGESTION FAILED: " + e.getMessage() + " ===");
			e.printStackTrace();
			System.exit(1);  // Выход с ошибкой
		}

		// Принудительно завершаем приложение после загрузки
		System.exit(0);
	}
}