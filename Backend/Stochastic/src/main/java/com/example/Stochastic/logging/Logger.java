package com.example.Stochastic.logging;

import org.slf4j.LoggerFactory;
import java.time.LocalDateTime;
import java.time.format.DateTimeFormatter;

public class Logger {

    private final org.slf4j.Logger log;
    private static final String SEPARATOR = "=".repeat(80);
    private static final DateTimeFormatter FORMATTER =
            DateTimeFormatter.ofPattern("yyyy-MM-dd HH:mm:ss.SSS");

    private Logger(Class<?> clazz) {
        this.log = LoggerFactory.getLogger(clazz);
    }

    public static Logger getLogger(Class<?> clazz) {
        return new Logger(clazz);
    }

    public void separator() {
        log.info(SEPARATOR);
    }

    public void header(String title) {
        log.info("");
        log.info(SEPARATOR);
        log.info("🚀 {}", title);
        log.info("📅 Started at: {}", LocalDateTime.now().format(FORMATTER));
        log.info(SEPARATOR);
    }

    public void info(String message, Object... args) {
        log.info(message, args);
    }

    public void warn(String message, Object... args) {
        log.warn(message, args);
    }

    public void error(String message, Object... args) {
        log.error(message, args);
    }

    public void debug(String message, Object... args) {
        log.debug(message, args);
    }

    public void stat(String label, String value) {
        log.info("   {}: {}", label, value);
    }

    public void progress(String message, Object... args) {
        log.info("   📊 {}", String.format(message.toString(), args));
    }

    public void success(String message, Object... args) {
        log.info("   ✅ {}", String.format(message.toString(), args));
    }

    public void failure(String message, Object... args) {
        log.info("   ❌ {}", String.format(message.toString(), args));
    }

    public void warning(String message, Object... args) {
        log.info("   ⚠️ {}", String.format(message.toString(), args));
    }

    public void finish(String title, LocalDateTime startTime) {
        LocalDateTime endTime = LocalDateTime.now();
        log.info("");
        log.info(SEPARATOR);
        log.info("✅ {}", title);
        log.info(SEPARATOR);
        log.info("   📅 Started:  {}", startTime.format(FORMATTER));
        log.info("   📅 Finished: {}", endTime.format(FORMATTER));
        long duration = java.time.Duration.between(startTime, endTime).toMillis();
        log.info("   ⏱️  Duration: {} ms ({} sec)", duration, duration / 1000);
        log.info(SEPARATOR);
    }
}