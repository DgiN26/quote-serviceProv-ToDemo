package com.example.OTCHET.model;

import com.fasterxml.jackson.annotation.JsonIgnoreProperties;
import com.fasterxml.jackson.annotation.JsonProperty;
import java.math.BigDecimal;

@JsonIgnoreProperties(ignoreUnknown = true)
public class TradeClosedEvent {

    @JsonProperty("type")
    private String type;

    @JsonProperty("seq")
    private long seq;

    @JsonProperty("tradeId")
    private String tradeId;

    @JsonProperty("marketDate")
    private String marketDate;

    @JsonProperty("marketTime")
    private String marketTime;

    @JsonProperty("symbol")
    private String symbol;

    @JsonProperty("positionType")
    private String positionType;

    @JsonProperty("entryPrice")
    private BigDecimal entryPrice;

    @JsonProperty("exitPrice")
    private BigDecimal exitPrice;

    @JsonProperty("profit")
    private BigDecimal profit;

    @JsonProperty("profitPercent")
    private BigDecimal profitPercent;

    @JsonProperty("closeReason")
    private String closeReason;

    @JsonProperty("entryTime")
    private String entryTime;

    @JsonProperty("exitTime")
    private String exitTime;

    @JsonProperty("currentCapital")
    private BigDecimal currentCapital;

    @JsonProperty("totalPnl")
    private BigDecimal totalPnl;

    @JsonProperty("totalPnlPercent")
    private BigDecimal totalPnlPercent;

    @JsonProperty("totalTrades")
    private int totalTrades;

    // ==================== ГЕТТЕРЫ И СЕТТЕРЫ ====================

    public String getType() {
        return type;
    }

    public void setType(String type) {
        this.type = type;
    }

    public long getSeq() {
        return seq;
    }

    public void setSeq(long seq) {
        this.seq = seq;
    }

    public String getTradeId() {
        return tradeId;
    }

    public void setTradeId(String tradeId) {
        this.tradeId = tradeId;
    }

    public String getMarketDate() {
        return marketDate;
    }

    public void setMarketDate(String marketDate) {
        this.marketDate = marketDate;
    }

    public String getMarketTime() {
        return marketTime;
    }

    public void setMarketTime(String marketTime) {
        this.marketTime = marketTime;
    }

    public String getSymbol() {
        return symbol;
    }

    public void setSymbol(String symbol) {
        this.symbol = symbol;
    }

    public String getPositionType() {
        return positionType;
    }

    public void setPositionType(String positionType) {
        this.positionType = positionType;
    }

    public BigDecimal getEntryPrice() {
        return entryPrice;
    }

    public void setEntryPrice(BigDecimal entryPrice) {
        this.entryPrice = entryPrice;
    }

    public BigDecimal getExitPrice() {
        return exitPrice;
    }

    public void setExitPrice(BigDecimal exitPrice) {
        this.exitPrice = exitPrice;
    }

    public BigDecimal getProfit() {
        return profit;
    }

    public void setProfit(BigDecimal profit) {
        this.profit = profit;
    }

    public BigDecimal getProfitPercent() {
        return profitPercent;
    }

    public void setProfitPercent(BigDecimal profitPercent) {
        this.profitPercent = profitPercent;
    }

    public String getCloseReason() {
        return closeReason;
    }

    public void setCloseReason(String closeReason) {
        this.closeReason = closeReason;
    }

    public String getEntryTime() {
        return entryTime;
    }

    public void setEntryTime(String entryTime) {
        this.entryTime = entryTime;
    }

    public String getExitTime() {
        return exitTime;
    }

    public void setExitTime(String exitTime) {
        this.exitTime = exitTime;
    }

    public BigDecimal getCurrentCapital() {
        return currentCapital;
    }

    public void setCurrentCapital(BigDecimal currentCapital) {
        this.currentCapital = currentCapital;
    }

    public BigDecimal getTotalPnl() {
        return totalPnl;
    }

    public void setTotalPnl(BigDecimal totalPnl) {
        this.totalPnl = totalPnl;
    }

    public BigDecimal getTotalPnlPercent() {
        return totalPnlPercent;
    }

    public void setTotalPnlPercent(BigDecimal totalPnlPercent) {
        this.totalPnlPercent = totalPnlPercent;
    }

    public int getTotalTrades() {
        return totalTrades;
    }

    public void setTotalTrades(int totalTrades) {
        this.totalTrades = totalTrades;
    }

    @Override
    public String toString() {
        return "TradeClosedEvent{" +
                "tradeId='" + tradeId + '\'' +
                ", marketDate='" + marketDate + '\'' +
                ", symbol='" + symbol + '\'' +
                ", positionType='" + positionType + '\'' +
                ", profit=" + profit +
                ", closeReason='" + closeReason + '\'' +
                '}';
    }
}