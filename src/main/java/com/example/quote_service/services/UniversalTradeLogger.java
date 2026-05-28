package com.example.quote_service.services;

import java.io.File;
import java.io.FileWriter;
import java.io.PrintWriter;
import java.time.Duration;
import java.time.LocalDateTime;
import java.time.format.DateTimeFormatter;

/**
 * Универсальный логгер для торговых стратегий.
 *
 * v2.0 — исправления:
 * - Человекочитаемый формат чисел (1 000 000 вместо 1,00M)
 * - Отображение суммы в открытых позициях
 * - Корректный возврат замороженного капитала
 */
public class UniversalTradeLogger {

    private static final DateTimeFormatter FMT = DateTimeFormatter.ofPattern("yyyy-MM-dd HH:mm:ss");

    private final String strategyName;
    private final String logFilePath;
    private final long progressIntervalMs;

    private PrintWriter writer;
    private long lastProgressTime = 0;
    private int tradeCount = 0;
    private org.slf4j.Logger log;

    public UniversalTradeLogger(String strategyName, String logFilePath) {
        this(strategyName, logFilePath, 5000);
    }

    public UniversalTradeLogger(String strategyName, String logFilePath, long progressIntervalMs) {
        this.strategyName = strategyName;
        this.logFilePath = logFilePath;
        this.progressIntervalMs = progressIntervalMs;
    }

    public void init(org.slf4j.Logger strategyLog) {
        this.log = strategyLog;
        try {
            new File("logs").mkdirs();
            writer = new PrintWriter(new FileWriter(logFilePath, false));
            writer.println("=".repeat(150));
            writer.println(strategyName + " - ЖУРНАЛ СДЕЛОК");
            writer.println("Создан: " + LocalDateTime.now().format(FMT));
            writer.println("=".repeat(150));
            writer.printf("%-6s | %-12s | %-6s | %-14s | %-19s | %-19s | %12s | %12s | %+14s | %s%n",
                    "№", "СИМВОЛ", "ТИП", "СИГНАЛ", "ВХОД", "ВЫХОД", "ЦЕНА ВХ", "ЦЕНА ВЫХ", "ПРИБЫЛЬ", "ДАТА");
            writer.println("-".repeat(150));
            writer.flush();
        } catch (Exception e) {
            log.error("{}: не удалось создать файл лога: {}", strategyName, e.getMessage());
        }
    }

    public void logTrade(int id, String symbol, String type, String signal,
                         double entryPrice, double exitPrice, double profit,
                         String date, double size,
                         LocalDateTime buyTime, LocalDateTime sellTime) {
        if (writer == null) return;

        tradeCount++;

        writer.printf("%-6d | %-12s | %-6s | %-14s | %-19s | %-19s | %12.2f | %12.2f | %+14.2f | %s%n",
                id, symbol, type, signal,
                buyTime != null ? buyTime.format(FMT) : "N/A",
                sellTime != null ? sellTime.format(FMT) : "OPEN",
                entryPrice, exitPrice, profit, date);

        if (tradeCount % 100 == 0) {
            writer.flush();
        }
    }

    /**
     * Прогресс с информацией о замороженном капитале.
     */
    public void logProgress(long minutesProcessed, double freeCapital, double frozenCapital,
                            int tradesCount, int winRate) {
        if (log == null) return;

        long now = System.currentTimeMillis();
        if (now - lastProgressTime >= progressIntervalMs) {
            lastProgressTime = now;
            double totalCapital = freeCapital + frozenCapital;
            log.info("   📊 {} | минут: {} | свободно: {} | в позициях: {} | сделок: {} | Win: {}%",
                    strategyName,
                    formatNumber(minutesProcessed),
                    formatMoney(freeCapital),
                    formatMoney(frozenCapital),
                    tradesCount,
                    winRate);
        }
    }

    /**
     * Упрощённый прогресс (без замороженного капитала).
     */
    public void logProgress(long minutesProcessed, double currentCapital, int tradesCount, int winRate) {
        logProgress(minutesProcessed, currentCapital, 0, tradesCount, winRate);
    }

    /**
     * Финальный отчёт с полной информацией.
     */
    public void printReport(LocalDateTime startTime, long minutesProcessed,
                            double finalCapital, double initialCapital,
                            double frozenCapital, int tradesCount, int winRate,
                            long divergenceSignals, long crossoverSignals) {
        if (log == null) return;

        close();

        Duration duration = Duration.between(startTime, LocalDateTime.now());
        double profit = finalCapital - initialCapital;
        double profitPercent = profit * 100.0 / initialCapital;

        log.info("");
        log.info("=".repeat(65));
        log.info("   {} — ИТОГОВЫЙ ОТЧЁТ", strategyName);
        log.info("=".repeat(65));
        log.info("   Минут: {} | Сделок: {} | Win: {}%",
                formatNumber(minutesProcessed), tradesCount, winRate);
        log.info("   Сигналов: дивергенций={}, кроссоверов={}", divergenceSignals, crossoverSignals);
        log.info("   -------------------------------------------------");
        log.info("   Начальный капитал:     {}", formatMoney(initialCapital));
        log.info("   Финальный капитал:     {}", formatMoney(finalCapital));
        log.info("   В позициях:            {}", formatMoney(frozenCapital));
        log.info("   ВСЕГО (своб + поз):    {}", formatMoney(finalCapital + frozenCapital));
        log.info("   Прибыль/убыток:        {} ({}%)", formatMoney(profit), String.format("%.1f", profitPercent));
        log.info("=".repeat(65));
    }

    /**
     * Простой финальный отчёт.
     */
    public void printSimpleReport(LocalDateTime startTime, long minutesProcessed,
                                  double freeCapital, double initialCapital,
                                  double frozenCapital, int tradesCount, int winRate) {
        if (log == null) return;

        close();

        Duration duration = Duration.between(startTime, LocalDateTime.now());
        double profit = freeCapital + frozenCapital - initialCapital;
        double profitPercent = profit * 100.0 / initialCapital;
        double totalCapital = freeCapital + frozenCapital;

        log.info("");
        log.info("=".repeat(60));
        log.info("   {} — ИТОГОВЫЙ ОТЧЁТ", strategyName);
        log.info("=".repeat(60));
        log.info("   Минут: {} | Сделок: {} | Win: {}%",
                formatNumber(minutesProcessed), tradesCount, winRate);
        log.info("   -------------------------------------------------");
        log.info("   Начальный капитал:  {}", formatMoney(initialCapital));
        log.info("   Свободных средств:  {}", formatMoney(freeCapital));
        log.info("   В позициях:         {}", formatMoney(frozenCapital));
        log.info("   ВСЕГО (своб + поз): {}", formatMoney(totalCapital));
        log.info("   Прибыль/убыток:     {} ({}%)", formatMoney(profit), String.format("%.1f", profitPercent));
        log.info("   -------------------------------------------------");
        log.info("   ⏱️  Длительность: {} сек", duration.getSeconds());
        log.info("   📁 Лог сделок: {}", logFilePath);
        log.info("=".repeat(60));
    }

    public void close() {
        if (writer != null) {
            try {
                writer.flush();
                writer.close();
            } catch (Exception ignored) {}
            writer = null;
        }
    }

    // ==================== Форматирование ====================

    /**
     * Форматирует число с разделителями разрядов.
     * 1000000 → "1 000 000"
     * 15133518 → "15 133 518"
     */
    public static String formatNumber(long n) {
        return String.format("%,d", n).replace(',', ' ');
    }

    /**
     * Форматирует денежную сумму.
     * 1000000 → "1 000 000"
     * 301996 → "301 996"
     * 45.50 → "45.50"
     */
    public static String formatMoney(double amount) {
        if (Math.abs(amount) >= 1) {
            return String.format(java.util.Locale.US, "%,.2f", amount).replace(',', ' ');
        }
        return String.format(java.util.Locale.US, "%.4f", amount);
    }
}