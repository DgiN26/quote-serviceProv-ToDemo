package com.example.Univers;

import com.example.Univers.logging.Logger;
import org.springframework.boot.SpringApplication;
import org.springframework.boot.autoconfigure.SpringBootApplication;
import org.springframework.boot.web.embedded.tomcat.TomcatServletWebServerFactory;
import org.springframework.boot.web.servlet.server.ServletWebServerFactory;
import org.springframework.context.ConfigurableApplicationContext;
import org.springframework.context.annotation.Bean;
import org.springframework.core.task.AsyncTaskExecutor;
import org.springframework.scheduling.concurrent.ThreadPoolTaskExecutor;

import java.util.concurrent.ExecutorService;
import java.util.concurrent.TimeUnit;

@SpringBootApplication
public class UniversApplication {

    private static final Logger log = Logger.getLogger(UniversApplication.class);
    private static ConfigurableApplicationContext context;
    private static AsyncTaskExecutor asyncExecutor;

    public static void main(String[] args) {
        context = SpringApplication.run(UniversApplication.class, args);

        // Получаем AsyncExecutor для graceful shutdown
        if (context.containsBean("taskExecutor")) {
            asyncExecutor = (AsyncTaskExecutor) context.getBean("taskExecutor");
        }

        Runtime.getRuntime().addShutdownHook(new Thread(() -> {
            log.info("");
            log.separator();
            log.info("🛑 SHUTTING DOWN UNIVERS MICROSERVICE...");
            log.separator();

            // 1. Останавливаем приём новых запросов
            log.info("   ⏸️ Stopping accepting new requests...");
            if (context != null) {
                try {
                    context.close();
                    log.info("   ✅ Spring context closed");
                } catch (Exception e) {
                    log.warning("   ⚠️ Error closing Spring context: {}", e.getMessage());
                }
            }

            // 2. Ждём завершения активных асинхронных задач
            if (asyncExecutor instanceof ThreadPoolTaskExecutor) {
                ThreadPoolTaskExecutor executor = (ThreadPoolTaskExecutor) asyncExecutor;
                ExecutorService threadPool = executor.getThreadPoolExecutor();

                log.info("   ⏳ Waiting for active tasks to complete...");
                threadPool.shutdown(); // запрещаем новые задачи
                try {
                    if (!threadPool.awaitTermination(30, TimeUnit.SECONDS)) {
                        log.warning("   ⚠️ Force shutdown after 30 seconds");
                        threadPool.shutdownNow();
                    }
                    log.info("   ✅ All tasks completed");
                } catch (InterruptedException e) {
                    threadPool.shutdownNow();
                    Thread.currentThread().interrupt();
                }
            }

            // 3. Даём время на завершение текущих операций
            try {
                TimeUnit.SECONDS.sleep(2);
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
            }

            log.info("   ✅ Graceful shutdown completed");
            log.separator();
        }));

        log.info("");
        log.separator();
        log.info("🚀 UNIVERS Strategy Microservice Started!");
        log.info("📊 ClickHouse tables auto-created if needed");
        log.info("🎯 Available strategies: 10");
        log.info("   1. stochastic      6. ma_cross");
        log.info("   2. rsi             7. elliott");
        log.info("   3. macd            8. adx");
        log.info("   4. bollinger       9. ichimoku");
        log.info("   5. keltner         10. turtle");
        log.info("📡 REST API: POST /api/univers/calculate");
        log.info("🛑 Press Ctrl+C for graceful shutdown");
        log.separator();
    }

    @Bean(name = "taskExecutor")
    public AsyncTaskExecutor taskExecutor() {
        ThreadPoolTaskExecutor executor = new ThreadPoolTaskExecutor();
        executor.setCorePoolSize(4);
        executor.setMaxPoolSize(10);
        executor.setQueueCapacity(100);
        executor.setThreadNamePrefix("async-");
        executor.setWaitForTasksToCompleteOnShutdown(true);  // КЛЮЧЕВОЙ ПАРАМЕТР!
        executor.setAwaitTerminationSeconds(30);              // Максимум 30 секунд ожидания
        executor.initialize();
        return executor;
    }

    @Bean
    public ServletWebServerFactory servletContainer() {
        TomcatServletWebServerFactory factory = new TomcatServletWebServerFactory();
        factory.addConnectorCustomizers(connector -> {
            connector.setProperty("connectionTimeout", "30000");
            connector.setProperty("maxThreads", "200");
            connector.setProperty("minSpareThreads", "10");
            connector.setProperty("acceptCount", "100");
        });
        return factory;
    }
}