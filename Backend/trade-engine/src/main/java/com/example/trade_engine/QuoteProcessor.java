package com.example.trade_engine;

import java.time.LocalDateTime;
import java.time.format.DateTimeFormatter;
import java.util.*;
import java.util.stream.Collectors;

/**
 * Обрабатывает минуты: фильтрует, сортирует, присваивает стратегию,
 * отправляет в выходной топик.
 */
public class QuoteProcessor {

    private static final DateTimeFormatter FMT = DateTimeFormatter.ofPattern("yyyy-MM-dd HH:mm:ss");

    private final QuoteReader quoteReader;
    final SignalWriter signalWriter;

    public QuoteProcessor(String bootstrapServers, String rawTopic, int totalPartitions) {
        this.quoteReader = new QuoteReader(bootstrapServers, rawTopic, totalPartitions);
        this.signalWriter = new SignalWriter(bootstrapServers);
    }

    /**
     * Обрабатывает заказ клиента.
     * 1. Читает минуты из Kafka
     * 2. Сортирует
     * 3. Присваивает strategy
     * 4. Отправляет в market.signals.{strategy}
     *
     * @return количество отправленных сигналов
     */
    public int process(TradeRequest request) {
        log("📥 Обработка заказа " + request.getOrderId() + ": " +
                request.getSymbols().size() + " символов, стратегия " + request.getStrategy());

        List<QuoteReader.MinuteBar> minutes = quoteReader.readQuotes(
                request.getSymbols(),
                request.getStartDate(),
                request.getEndDate()
        );
        log("  Прочитано " + formatNumber(minutes.size()) + " минут");

        if (minutes.isEmpty()) {
            log("  ⚠️ Нет данных");
            return 0;
        }

        // Батчевая отправка — одна операция вместо 500K
        long start = System.currentTimeMillis();
        int sent = signalWriter.sendBatch(request.getStrategy(), request.getOrderId(), minutes);
        long time = System.currentTimeMillis() - start;

        log("  ✅ Отправлено " + formatNumber(sent) + " записей за " + time + " мс");
        return sent;
    }

    private String formatNumber(long n) {
        return String.format("%,d", n).replace(',', ' ');
    }

    private void log(String msg) {
        System.out.println(LocalDateTime.now().format(FMT) + "  [Processor] " + msg);
    }

    public void close() {
        signalWriter.close();
    }
}