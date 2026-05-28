// model/Quote.java
package com.example.quote_service.model;

import java.math.BigDecimal;
import java.math.RoundingMode;
import java.time.Instant;
import java.time.LocalDateTime;
import java.time.ZoneId;
import java.time.format.DateTimeFormatter;

public class Quote {
    private String symbol;
    private BigDecimal price;
    private BigDecimal volume;
    private Long timestamp;
    private LocalDateTime dateTime;

    // Новые поля для дополнительной информации
    private BigDecimal change24h;      // Изменение за 24 часа
    private BigDecimal changePercent24h; // Процент изменения за 24 часа
    private BigDecimal high24h;         // Максимум за 24 часа
    private BigDecimal low24h;          // Минимум за 24 часа
    private BigDecimal bid;             // Цена покупки
    private BigDecimal ask;             // Цена продажи
    private Long volume24h;             // Объем за 24 часа
    private BigDecimal marketCap;       // Рыночная капитализация

    // Статистика за сессию
    private BigDecimal sessionHigh;     // Максимум за сессию
    private BigDecimal sessionLow;      // Минимум за сессию
    private Long tradeCount;            // Количество сделок

    public Quote() {}

    public Quote(String symbol, BigDecimal price, BigDecimal volume, Long timestamp) {
        this.symbol = symbol;
        this.price = price;
        this.volume = volume;
        this.timestamp = timestamp;
        this.dateTime = Instant.ofEpochSecond(timestamp)
                .atZone(ZoneId.systemDefault())
                .toLocalDateTime();
    }

    // Getters and Setters
    public String getSymbol() { return symbol; }
    public void setSymbol(String symbol) { this.symbol = symbol; }

    public BigDecimal getPrice() { return price; }
    public void setPrice(BigDecimal price) { this.price = price; }

    public BigDecimal getVolume() { return volume; }
    public void setVolume(BigDecimal volume) { this.volume = volume; }

    public Long getTimestamp() { return timestamp; }
    public void setTimestamp(Long timestamp) {
        this.timestamp = timestamp;
        this.dateTime = Instant.ofEpochSecond(timestamp)
                .atZone(ZoneId.systemDefault())
                .toLocalDateTime();
    }

    public LocalDateTime getDateTime() { return dateTime; }
    public void setDateTime(LocalDateTime dateTime) { this.dateTime = dateTime; }

    public BigDecimal getChange24h() { return change24h; }
    public void setChange24h(BigDecimal change24h) { this.change24h = change24h; }

    public BigDecimal getChangePercent24h() { return changePercent24h; }
    public void setChangePercent24h(BigDecimal changePercent24h) {
        this.changePercent24h = changePercent24h.setScale(2, RoundingMode.HALF_UP);
    }

    public BigDecimal getHigh24h() { return high24h; }
    public void setHigh24h(BigDecimal high24h) { this.high24h = high24h; }

    public BigDecimal getLow24h() { return low24h; }
    public void setLow24h(BigDecimal low24h) { this.low24h = low24h; }

    public BigDecimal getBid() { return bid; }
    public void setBid(BigDecimal bid) { this.bid = bid; }

    public BigDecimal getAsk() { return ask; }
    public void setAsk(BigDecimal ask) { this.ask = ask; }

    public Long getVolume24h() { return volume24h; }
    public void setVolume24h(Long volume24h) { this.volume24h = volume24h; }

    public BigDecimal getMarketCap() { return marketCap; }
    public void setMarketCap(BigDecimal marketCap) { this.marketCap = marketCap; }

    public BigDecimal getSessionHigh() { return sessionHigh; }
    public void setSessionHigh(BigDecimal sessionHigh) { this.sessionHigh = sessionHigh; }

    public BigDecimal getSessionLow() { return sessionLow; }
    public void setSessionLow(BigDecimal sessionLow) { this.sessionLow = sessionLow; }

    public Long getTradeCount() { return tradeCount; }
    public void setTradeCount(Long tradeCount) { this.tradeCount = tradeCount; }

    // Вспомогательные методы
    public String getFormattedPrice() {
        return String.format("$%,.2f", price);
    }

    public String getFormattedVolume() {
        if (volume.longValue() > 1_000_000) {
            return String.format("%.2fM", volume.longValue() / 1_000_000.0);
        } else if (volume.longValue() > 1_000) {
            return String.format("%.1fK", volume.longValue() / 1000.0);
        }
        return volume.toString();
    }

    public String getChangeSymbol() {
        if (changePercent24h == null) return "→";
        return changePercent24h.compareTo(BigDecimal.ZERO) > 0 ? "↑" :
                changePercent24h.compareTo(BigDecimal.ZERO) < 0 ? "↓" : "→";
    }

    public String getSpread() {
        if (ask != null && bid != null) {
            return String.format("$%.2f", ask.subtract(bid));
        }
        return "N/A";
    }

    @Override
    public String toString() {
        DateTimeFormatter timeFormatter = DateTimeFormatter.ofPattern("HH:mm:ss");
        DateTimeFormatter dateFormatter = DateTimeFormatter.ofPattern("dd.MM");

        StringBuilder sb = new StringBuilder();
        sb.append(String.format("[%s %s] %s: %s ",
                dateTime.format(dateFormatter),
                dateTime.format(timeFormatter),
                symbol,
                getFormattedPrice()));

        if (changePercent24h != null) {
            sb.append(String.format("%s %.2f%% ",
                    getChangeSymbol(),
                    changePercent24h.abs()));
        }

        sb.append(String.format("| Vol: %s", getFormattedVolume()));

        if (high24h != null && low24h != null) {
            sb.append(String.format(" | Range: %s - %s",
                    getFormattedPrice(low24h),
                    getFormattedPrice(high24h)));
        }

        if (bid != null && ask != null) {
            sb.append(String.format(" | Spread: %s", getSpread()));
        }

        if (marketCap != null) {
            sb.append(String.format(" | MCap: %s", formatMarketCap(marketCap)));
        }

        return sb.toString();
    }

    private String getFormattedPrice(BigDecimal price) {
        return String.format("$%.2f", price);
    }

    private String formatMarketCap(BigDecimal marketCap) {
        if (marketCap.longValue() > 1_000_000_000_000L) {
            return String.format("%.2fT", marketCap.longValue() / 1_000_000_000_000.0);
        } else if (marketCap.longValue() > 1_000_000_000) {
            return String.format("%.2fB", marketCap.longValue() / 1_000_000_000.0);
        } else if (marketCap.longValue() > 1_000_000) {
            return String.format("%.2fM", marketCap.longValue() / 1_000_000.0);
        }
        return marketCap.toString();
    }
}