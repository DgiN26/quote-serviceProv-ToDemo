package com.example.OTCHET.model;

import java.util.ArrayList;
import java.util.List;

/**
 * Данные за один торговый день.
 * Хранит снапшот портфеля и все сделки за день.
 */
public class DailyData {

    private String marketDate;
    private PortfolioSnapshotEvent portfolioSnapshot;
    private final List<TradeClosedEvent> trades = new ArrayList<>();
    private int cumulativeTrades;
    private int cumulativeWinningTrades;
    private int cumulativeLosingTrades;

    public DailyData(String marketDate) {
        this.marketDate = marketDate;
    }

    /**
     * Добавляет закрытую сделку и обновляет накопительную статистику.
     */
    public void addTrade(TradeClosedEvent trade) {
        trades.add(trade);
        cumulativeTrades++;

        // ИСПРАВЛЕНО: проверка на null перед doubleValue()
        if (trade.getProfit() != null && trade.getProfit().doubleValue() > 0) {
            cumulativeWinningTrades++;
        } else {
            cumulativeLosingTrades++;
        }
    }

    /**
     * Устанавливает снапшот портфеля (последний за день).
     */
    public void setPortfolioSnapshot(PortfolioSnapshotEvent snapshot) {
        this.portfolioSnapshot = snapshot;
    }

    // ==================== ГЕТТЕРЫ ====================

    public String getMarketDate() {
        return marketDate;
    }

    public PortfolioSnapshotEvent getPortfolioSnapshot() {
        return portfolioSnapshot;
    }

    public List<TradeClosedEvent> getTrades() {
        return trades;
    }

    public int getCumulativeTrades() {
        return cumulativeTrades;
    }

    public int getCumulativeWinningTrades() {
        return cumulativeWinningTrades;
    }

    public int getCumulativeLosingTrades() {
        return cumulativeLosingTrades;
    }

    /**
     * Устанавливает накопительную статистику (при восстановлении из предыдущего дня).
     */
    public void setCumulativeStats(int totalTrades, int winningTrades, int losingTrades) {
        this.cumulativeTrades = totalTrades;
        this.cumulativeWinningTrades = winningTrades;
        this.cumulativeLosingTrades = losingTrades;
    }
}