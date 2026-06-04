package com.example.Univers.model;

import com.fasterxml.jackson.annotation.JsonIgnoreProperties;

import java.io.Serializable;

/**
 * Модель сигнала для торговли
 * Поддерживает все 10 стратегий: RSI, MACD, Bollinger, Stochastic, MA Cross, Turtle, Keltner, ADX, Ichimoku, Elliott
 */
@JsonIgnoreProperties(ignoreUnknown = true)
public class Signal implements Serializable {
    private static final long serialVersionUID = 1L;

    // ==================== ОСНОВНЫЕ ПОЛЯ ====================
    private String symbol;
    private String date;
    private String signalType;  // BUY / SELL / STRONG_BUY / STRONG_SELL / NONE
    private double strength;     // сила сигнала от 0 до 1

    // ==================== RSI ====================
    private double rsi;
    private String zone;         // OVERSOLD / OVERBOUGHT / NEUTRAL

    // ==================== MACD ====================
    private double macdLine;
    private double signalLine;
    private double histogram;

    // ==================== BOLLINGER ====================
    private double upperBand;
    private double middleBand;
    private double lowerBand;

    // ==================== STOCHASTIC ====================
    private double slowK;
    private double slowD;
    private String crossType;    // GOLDEN_CROSS / DEATH_CROSS

    // ==================== MA CROSS ====================
    private double maFast;
    private double maSlow;

    // ==================== TURTLE ====================
    private double highEntry;
    private double lowEntry;
    private double highExit;
    private double lowExit;

    // ==================== KELTNER ====================
    private double keltnerUpper;
    private double keltnerMiddle;
    private double keltnerLower;
    private double atr;

    // ==================== ADX ====================
    private double plusDi;
    private double minusDi;
    private double adx;
    private String direction;    // BULLISH / BEARISH / NEUTRAL

    // ==================== ICHIMOKU ====================
    private double tenkan;
    private double kijun;
    private double senkouA;
    private double senkouB;
    private String cloudPosition;  // ABOVE / BELOW / INSIDE

    // ==================== ELLIOTT ====================
    private double fibRatio;
    private boolean fibOk;
    private String waveType;
    private String wavePhase;

    // ==================== TREND ====================
    private String trend;        // BULLISH / BEARISH / NEUTRAL

    // ==================== КОНСТРУКТОРЫ ====================

    public Signal() {}

    public Signal(String symbol, String date, String signalType) {
        this.symbol = symbol;
        this.date = date;
        this.signalType = signalType;
        this.strength = 1.0;
    }

    public Signal(String symbol, String date, String signalType, double strength) {
        this.symbol = symbol;
        this.date = date;
        this.signalType = signalType;
        this.strength = strength;
    }

    // ==================== ГЕТТЕРЫ И СЕТТЕРЫ ====================

    public String getSymbol() { return symbol; }
    public void setSymbol(String symbol) { this.symbol = symbol; }

    public String getDate() { return date; }
    public void setDate(String date) { this.date = date; }

    public String getSignalType() { return signalType; }
    public void setSignalType(String signalType) { this.signalType = signalType; }

    public double getStrength() { return strength; }
    public void setStrength(double strength) { this.strength = strength; }

    // RSI
    public double getRsi() { return rsi; }
    public void setRsi(double rsi) { this.rsi = rsi; }

    public String getZone() { return zone; }
    public void setZone(String zone) { this.zone = zone; }

    // MACD
    public double getMacdLine() { return macdLine; }
    public void setMacdLine(double macdLine) { this.macdLine = macdLine; }

    public double getSignalLine() { return signalLine; }
    public void setSignalLine(double signalLine) { this.signalLine = signalLine; }

    public double getHistogram() { return histogram; }
    public void setHistogram(double histogram) { this.histogram = histogram; }

    // Bollinger
    public double getUpperBand() { return upperBand; }
    public void setUpperBand(double upperBand) { this.upperBand = upperBand; }

    public double getMiddleBand() { return middleBand; }
    public void setMiddleBand(double middleBand) { this.middleBand = middleBand; }

    public double getLowerBand() { return lowerBand; }
    public void setLowerBand(double lowerBand) { this.lowerBand = lowerBand; }

    // Stochastic
    public double getSlowK() { return slowK; }
    public void setSlowK(double slowK) { this.slowK = slowK; }

    public double getSlowD() { return slowD; }
    public void setSlowD(double slowD) { this.slowD = slowD; }

    public String getCrossType() { return crossType; }
    public void setCrossType(String crossType) { this.crossType = crossType; }

    // MA Cross
    public double getMaFast() { return maFast; }
    public void setMaFast(double maFast) { this.maFast = maFast; }

    public double getMaSlow() { return maSlow; }
    public void setMaSlow(double maSlow) { this.maSlow = maSlow; }

    // Turtle
    public double getHighEntry() { return highEntry; }
    public void setHighEntry(double highEntry) { this.highEntry = highEntry; }

    public double getLowEntry() { return lowEntry; }
    public void setLowEntry(double lowEntry) { this.lowEntry = lowEntry; }

    public double getHighExit() { return highExit; }
    public void setHighExit(double highExit) { this.highExit = highExit; }

    public double getLowExit() { return lowExit; }
    public void setLowExit(double lowExit) { this.lowExit = lowExit; }

    // Keltner
    public double getKeltnerUpper() { return keltnerUpper; }
    public void setKeltnerUpper(double keltnerUpper) { this.keltnerUpper = keltnerUpper; }

    public double getKeltnerMiddle() { return keltnerMiddle; }
    public void setKeltnerMiddle(double keltnerMiddle) { this.keltnerMiddle = keltnerMiddle; }

    public double getKeltnerLower() { return keltnerLower; }
    public void setKeltnerLower(double keltnerLower) { this.keltnerLower = keltnerLower; }

    public double getAtr() { return atr; }
    public void setAtr(double atr) { this.atr = atr; }

    // ADX
    public double getPlusDi() { return plusDi; }
    public void setPlusDi(double plusDi) { this.plusDi = plusDi; }

    public double getMinusDi() { return minusDi; }
    public void setMinusDi(double minusDi) { this.minusDi = minusDi; }

    public double getAdx() { return adx; }
    public void setAdx(double adx) { this.adx = adx; }

    public String getDirection() { return direction; }
    public void setDirection(String direction) { this.direction = direction; }

    // Ichimoku
    public double getTenkan() { return tenkan; }
    public void setTenkan(double tenkan) { this.tenkan = tenkan; }

    public double getKijun() { return kijun; }
    public void setKijun(double kijun) { this.kijun = kijun; }

    public double getSenkouA() { return senkouA; }
    public void setSenkouA(double senkouA) { this.senkouA = senkouA; }

    public double getSenkouB() { return senkouB; }
    public void setSenkouB(double senkouB) { this.senkouB = senkouB; }

    public String getCloudPosition() { return cloudPosition; }
    public void setCloudPosition(String cloudPosition) { this.cloudPosition = cloudPosition; }

    // Elliott
    public double getFibRatio() { return fibRatio; }
    public void setFibRatio(double fibRatio) { this.fibRatio = fibRatio; }

    public boolean isFibOk() { return fibOk; }
    public void setFibOk(boolean fibOk) { this.fibOk = fibOk; }

    public String getWaveType() { return waveType; }
    public void setWaveType(String waveType) { this.waveType = waveType; }

    public String getWavePhase() { return wavePhase; }
    public void setWavePhase(String wavePhase) { this.wavePhase = wavePhase; }

    // Trend
    public String getTrend() { return trend; }
    public void setTrend(String trend) { this.trend = trend; }

    // ==================== ВСПОМОГАТЕЛЬНЫЕ МЕТОДЫ ====================

    public boolean isBuy() {
        return "BUY".equals(signalType) || "STRONG_BUY".equals(signalType);
    }

    public boolean isSell() {
        return "SELL".equals(signalType) || "STRONG_SELL".equals(signalType);
    }

    public boolean isStrong() {
        return "STRONG_BUY".equals(signalType) || "STRONG_SELL".equals(signalType);
    }

    public boolean isGoldenCross() {
        return "GOLDEN_CROSS".equals(crossType);
    }

    public boolean isDeathCross() {
        return "DEATH_CROSS".equals(crossType);
    }

    public boolean isOversold() {
        return "OVERSOLD".equals(zone);
    }

    public boolean isOverbought() {
        return "OVERBOUGHT".equals(zone);
    }

    public boolean isBullish() {
        return "BULLISH".equals(trend) || "BULLISH".equals(direction);
    }

    public boolean isBearish() {
        return "BEARISH".equals(trend) || "BEARISH".equals(direction);
    }

    public boolean isInsideCloud() {
        return "INSIDE".equals(cloudPosition);
    }

    public boolean isAboveCloud() {
        return "ABOVE".equals(cloudPosition);
    }

    public boolean isBelowCloud() {
        return "BELOW".equals(cloudPosition);
    }

    public boolean isFibValid() {
        return fibOk;
    }

    // ==================== TO STRING ====================

    @Override
    public String toString() {
        return "Signal{" +
                "symbol='" + symbol + '\'' +
                ", date='" + date + '\'' +
                ", signalType='" + signalType + '\'' +
                ", strength=" + strength +
                '}';
    }

    public String toFullString() {
        return "Signal{" +
                "symbol='" + symbol + '\'' +
                ", date='" + date + '\'' +
                ", signalType='" + signalType + '\'' +
                ", strength=" + strength +
                ", rsi=" + rsi +
                ", macdLine=" + macdLine +
                ", crossType='" + crossType + '\'' +
                ", zone='" + zone + '\'' +
                ", adx=" + adx +
                ", direction='" + direction + '\'' +
                ", cloudPosition='" + cloudPosition + '\'' +
                '}';
    }
}