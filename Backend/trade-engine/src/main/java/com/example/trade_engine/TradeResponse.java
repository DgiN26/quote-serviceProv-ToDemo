package com.example.trade_engine;

import java.util.List;

/**
 * Ответ клиенту с результатами расчёта стратегии.
 */
public class TradeResponse {

    private String orderId;
    private String strategy;
    private List<String> symbols;
    private long executionTimeMs;
    private Result result;

    public static class Result {
        private double finalCapital;
        private double totalProfit;
        private double profitPercent;
        private int totalTrades;
        private int winRate;
        private List<Signal> signals;
        private List<TradeEntry> trades;

        public double getFinalCapital() { return finalCapital; }
        public void setFinalCapital(double finalCapital) { this.finalCapital = finalCapital; }

        public double getTotalProfit() { return totalProfit; }
        public void setTotalProfit(double totalProfit) { this.totalProfit = totalProfit; }

        public double getProfitPercent() { return profitPercent; }
        public void setProfitPercent(double profitPercent) { this.profitPercent = profitPercent; }

        public int getTotalTrades() { return totalTrades; }
        public void setTotalTrades(int totalTrades) { this.totalTrades = totalTrades; }

        public int getWinRate() { return winRate; }
        public void setWinRate(int winRate) { this.winRate = winRate; }

        public List<Signal> getSignals() { return signals; }
        public void setSignals(List<Signal> signals) { this.signals = signals; }

        public List<TradeEntry> getTrades() { return trades; }
        public void setTrades(List<TradeEntry> trades) { this.trades = trades; }
    }

    public static class Signal {
        private String symbol;
        private String type;        // BUY, SELL
        private double price;
        private String time;
        private String reason;

        public Signal() {}
        public Signal(String symbol, String type, double price, String time, String reason) {
            this.symbol = symbol; this.type = type; this.price = price;
            this.time = time; this.reason = reason;
        }

        public String getSymbol() { return symbol; }
        public void setSymbol(String symbol) { this.symbol = symbol; }

        public String getType() { return type; }
        public void setType(String type) { this.type = type; }

        public double getPrice() { return price; }
        public void setPrice(double price) { this.price = price; }

        public String getTime() { return time; }
        public void setTime(String time) { this.time = time; }

        public String getReason() { return reason; }
        public void setReason(String reason) { this.reason = reason; }
    }

    public static class TradeEntry {
        private int id;
        private String symbol;
        private String type;
        private double entryPrice;
        private double exitPrice;
        private double profit;
        private String date;
        private String buyTime;
        private String sellTime;
        private String reason;
        private double size;

        public int getId() { return id; }
        public void setId(int id) { this.id = id; }

        public String getSymbol() { return symbol; }
        public void setSymbol(String symbol) { this.symbol = symbol; }

        public String getType() { return type; }
        public void setType(String type) { this.type = type; }

        public double getEntryPrice() { return entryPrice; }
        public void setEntryPrice(double entryPrice) { this.entryPrice = entryPrice; }

        public double getExitPrice() { return exitPrice; }
        public void setExitPrice(double exitPrice) { this.exitPrice = exitPrice; }

        public double getProfit() { return profit; }
        public void setProfit(double profit) { this.profit = profit; }

        public String getDate() { return date; }
        public void setDate(String date) { this.date = date; }

        public String getBuyTime() { return buyTime; }
        public void setBuyTime(String buyTime) { this.buyTime = buyTime; }

        public String getSellTime() { return sellTime; }
        public void setSellTime(String sellTime) { this.sellTime = sellTime; }

        public String getReason() { return reason; }
        public void setReason(String reason) { this.reason = reason; }

        public double getSize() { return size; }
        public void setSize(double size) { this.size = size; }
    }

    // Геттеры и сеттеры
    public String getOrderId() { return orderId; }
    public void setOrderId(String orderId) { this.orderId = orderId; }

    public String getStrategy() { return strategy; }
    public void setStrategy(String strategy) { this.strategy = strategy; }

    public List<String> getSymbols() { return symbols; }
    public void setSymbols(List<String> symbols) { this.symbols = symbols; }

    public long getExecutionTimeMs() { return executionTimeMs; }
    public void setExecutionTimeMs(long executionTimeMs) { this.executionTimeMs = executionTimeMs; }

    public Result getResult() { return result; }
    public void setResult(Result result) { this.result = result; }
}