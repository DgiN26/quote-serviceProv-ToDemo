package com.example.quote_service.config;

import org.springframework.stereotype.Component;

import java.io.File;
import java.io.FileWriter;
import java.io.PrintWriter;
import java.nio.file.Paths;
import java.time.Duration;
import java.time.LocalDateTime;
import java.time.format.DateTimeFormatter;
import java.util.concurrent.atomic.AtomicLong;

@Component
public class MetricsCollector {

    // Путь к папке logs в корне проекта
    private static final String LOGS_DIR = "logs";
    private static final String METRICS_FILE = LOGS_DIR + "/metrics_report.txt";

    // Метрики для отправки дампов
    private LocalDateTime dumpStartTime;
    private LocalDateTime dumpEndTime;
    private final AtomicLong dumpMessagesSent = new AtomicLong(0);
    private final AtomicLong dumpMessagesFailed = new AtomicLong(0);

    // Метрики для Kafka Streams
    private LocalDateTime streamStartTime;
    private LocalDateTime streamEndTime;
    private final AtomicLong streamMessagesReceived = new AtomicLong(0);
    private final AtomicLong streamMessagesProcessed = new AtomicLong(0);
    private final AtomicLong streamMessagesFiltered = new AtomicLong(0);

    private final StringBuilder reportBuffer = new StringBuilder();

    public MetricsCollector() {
        // Создаём папку logs, если её нет
        File logsDir = new File(LOGS_DIR);
        if (!logsDir.exists()) {
            logsDir.mkdirs();
            System.out.println("📁 Created logs directory: " + logsDir.getAbsolutePath());
        }
        System.out.println("📁 Metrics file will be saved to: " + Paths.get(METRICS_FILE).toAbsolutePath());
    }

    // ========== МЕТОДЫ ДЛЯ ДАМПОВ ==========

    public void dumpStarted() {
        dumpStartTime = LocalDateTime.now();
        dumpMessagesSent.set(0);
        dumpMessagesFailed.set(0);
        String msg = "📊 [METRICS] Dump sending started at: " + dumpStartTime;
        System.out.println(msg);
        reportBuffer.append(msg).append("\n");
        saveToFile();
    }

    public void dumpFinished() {
        dumpEndTime = LocalDateTime.now();

        String separator = "=".repeat(80);
        String title = "📊 [METRICS] DUMP SENDING COMPLETED";

        StringBuilder sb = new StringBuilder();
        sb.append("\n").append(separator).append("\n");
        sb.append(title).append("\n");
        sb.append(separator).append("\n");
        sb.append("   ✅ Messages sent:   ").append(String.format("%,d", dumpMessagesSent.get())).append("\n");
        sb.append("   ❌ Messages failed: ").append(String.format("%,d", dumpMessagesFailed.get())).append("\n");
        sb.append("   📅 Started at:      ").append(dumpStartTime).append("\n");
        sb.append("   📅 Finished at:     ").append(dumpEndTime).append("\n");

        long seconds = Duration.between(dumpStartTime, dumpEndTime).getSeconds();
        long millis = Duration.between(dumpStartTime, dumpEndTime).toMillis();
        sb.append("   ⏱️ Duration:         ").append(seconds).append(" sec (").append(millis).append(" ms)\n");

        if (seconds > 0) {
            double rate = (double) dumpMessagesSent.get() / seconds;
            sb.append("   📈 Rate:            ").append(String.format("%,.0f", rate)).append(" msg/sec\n");
        }
        sb.append(separator).append("\n");

        String output = sb.toString();
        System.out.print(output);
        reportBuffer.append(output);
        saveToFile();
    }

    public void incrementDumpSent() {
        dumpMessagesSent.incrementAndGet();
    }

    public void incrementDumpFailed() {
        dumpMessagesFailed.incrementAndGet();
    }

    // ========== МЕТОДЫ ДЛЯ KAFKA STREAMS ==========

    public void streamStarted() {
        streamStartTime = LocalDateTime.now();
        streamMessagesReceived.set(0);
        streamMessagesProcessed.set(0);
        streamMessagesFiltered.set(0);
        String msg = "📊 [METRICS] Kafka Stream started at: " + streamStartTime;
        System.out.println(msg);
        reportBuffer.append(msg).append("\n");
        saveToFile();
    }

    public void streamFinished() {
        streamEndTime = LocalDateTime.now();

        String separator = "=".repeat(80);
        String title = "📊 [METRICS] KAFKA STREAMS COMPLETED";

        StringBuilder sb = new StringBuilder();
        sb.append("\n").append(separator).append("\n");
        sb.append(title).append("\n");
        sb.append(separator).append("\n");
        sb.append("   📥 Received:   ").append(String.format("%,d", streamMessagesReceived.get())).append("\n");
        sb.append("   🔄 Processed:  ").append(String.format("%,d", streamMessagesProcessed.get())).append("\n");
        sb.append("   🎯 Filtered:   ").append(String.format("%,d", streamMessagesFiltered.get())).append("\n");
        sb.append("   📅 Started at: ").append(streamStartTime).append("\n");
        sb.append("   📅 Finished at: ").append(streamEndTime).append("\n");

        long seconds = Duration.between(streamStartTime, streamEndTime).getSeconds();
        long millis = Duration.between(streamStartTime, streamEndTime).toMillis();
        sb.append("   ⏱️ Duration:    ").append(seconds).append(" sec (").append(millis).append(" ms)\n");

        if (seconds > 0) {
            double rate = (double) streamMessagesProcessed.get() / seconds;
            sb.append("   📈 Rate:       ").append(String.format("%,.0f", rate)).append(" msg/sec\n");
        }
        sb.append(separator).append("\n");

        String output = sb.toString();
        System.out.print(output);
        reportBuffer.append(output);
        saveToFile();
    }

    public void incrementStreamReceived() {
        streamMessagesReceived.incrementAndGet();
    }

    public void incrementStreamProcessed() {
        streamMessagesProcessed.incrementAndGet();
    }

    public void incrementStreamFiltered() {
        streamMessagesFiltered.incrementAndGet();
    }

    // ========== GETTERS ==========

    public long getDumpMessagesSent() {
        return dumpMessagesSent.get();
    }

    public long getDumpMessagesFailed() {
        return dumpMessagesFailed.get();
    }

    public long getStreamMessagesReceived() {
        return streamMessagesReceived.get();
    }

    public long getStreamMessagesProcessed() {
        return streamMessagesProcessed.get();
    }

    public long getStreamMessagesFiltered() {
        return streamMessagesFiltered.get();
    }

    public Duration getDumpDuration() {
        if (dumpStartTime == null || dumpEndTime == null) return Duration.ZERO;
        return Duration.between(dumpStartTime, dumpEndTime);
    }

    public Duration getStreamDuration() {
        if (streamStartTime == null || streamEndTime == null) return Duration.ZERO;
        return Duration.between(streamStartTime, streamEndTime);
    }

    // ========== ПРОМЕЖУТОЧНЫЙ ВЫВОД ==========

    public void printProgress(String stage, long current, long total) {
        if (total > 0 && current % 10000 == 0) {
            int percent = (int) (current * 100 / total);
            String msg = String.format("📊 [METRICS] %s: %,d / %,d (%d%%)", stage, current, total, percent);
            System.out.println(msg);
            reportBuffer.append(msg).append("\n");
            saveToFile();
        }
    }

    // ========== СОХРАНЕНИЕ В ФАЙЛ ==========

    private void saveToFile() {
        try {
            // Создаём папку logs, если её нет
            File logsDir = new File(LOGS_DIR);
            if (!logsDir.exists()) {
                logsDir.mkdirs();
            }

            try (PrintWriter writer = new PrintWriter(new FileWriter(METRICS_FILE, false))) {
                writer.print(reportBuffer.toString());
                writer.flush();
            }
        } catch (Exception e) {
            System.err.println("❌ Failed to save metrics: " + e.getMessage());
        }
    }

    // ========== ВЫЗОВАЕТСЯ АВТОМАТИЧЕСКИ ПРИ ЗАВЕРШЕНИИ ==========

    public void saveFinalReport() {
        saveToFile();
        System.out.println("\n💾 Metrics saved to: " + Paths.get(METRICS_FILE).toAbsolutePath());
    }
}