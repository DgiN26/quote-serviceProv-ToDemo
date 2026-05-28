package com.example.OTCHET.model;

import com.fasterxml.jackson.annotation.JsonIgnoreProperties;
import com.fasterxml.jackson.annotation.JsonProperty;
import java.math.BigDecimal;

@JsonIgnoreProperties(ignoreUnknown = true)
public class PortfolioSnapshotEvent {

    @JsonProperty("type")
    private String type;

    @JsonProperty("seq")
    private long seq;

    @JsonProperty("marketDate")
    private String marketDate;

    @JsonProperty("marketTime")
    private String marketTime;

    @JsonProperty("freeCapital")
    private BigDecimal freeCapital;

    @JsonProperty("stockCapital")
    private BigDecimal stockCapital;

    @JsonProperty("totalCapital")
    private BigDecimal totalCapital;

    @JsonProperty("openPositionsCount")
    private int openPositionsCount;

    @JsonProperty("dayPnl")
    private BigDecimal dayPnl;

    @JsonProperty("totalPnl")
    private BigDecimal totalPnl;

    @JsonProperty("totalPnlPercent")
    private BigDecimal totalPnlPercent;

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

    public BigDecimal getFreeCapital() {
        return freeCapital;
    }

    public void setFreeCapital(BigDecimal freeCapital) {
        this.freeCapital = freeCapital;
    }

    public BigDecimal getStockCapital() {
        return stockCapital;
    }

    public void setStockCapital(BigDecimal stockCapital) {
        this.stockCapital = stockCapital;
    }

    public BigDecimal getTotalCapital() {
        return totalCapital;
    }

    public void setTotalCapital(BigDecimal totalCapital) {
        this.totalCapital = totalCapital;
    }

    public int getOpenPositionsCount() {
        return openPositionsCount;
    }

    public void setOpenPositionsCount(int openPositionsCount) {
        this.openPositionsCount = openPositionsCount;
    }

    public BigDecimal getDayPnl() {
        return dayPnl;
    }

    public void setDayPnl(BigDecimal dayPnl) {
        this.dayPnl = dayPnl;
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

    @Override
    public String toString() {
        return "PortfolioSnapshotEvent{" +
                "marketDate='" + marketDate + '\'' +
                ", totalCapital=" + totalCapital +
                ", openPositionsCount=" + openPositionsCount +
                ", totalPnl=" + totalPnl +
                '}';
    }
}