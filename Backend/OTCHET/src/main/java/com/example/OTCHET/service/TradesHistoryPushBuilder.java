package com.example.OTCHET.service;

import com.example.OTCHET.model.TradeClosedEvent;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.databind.node.ArrayNode;
import com.fasterxml.jackson.databind.node.ObjectNode;
import org.springframework.stereotype.Component;

import java.util.List;

@Component
public class TradesHistoryPushBuilder {

    private final ObjectMapper mapper = new ObjectMapper();

    /**
     * Строит Push 2: ИСТОРИЯ_СДЕЛОК
     */
    public String buildTradesHistory(String marketDate, List<TradeClosedEvent> trades,
                                     int totalTrades, int winningTrades, int losingTrades,
                                     int dayNumber) {
        ObjectNode json = mapper.createObjectNode();
        json.put("тип", "ИСТОРИЯ_СДЕЛОК");
        json.put("дата", marketDate);
        json.put("торговыйДень", dayNumber);
        json.put("всегоСделок", totalTrades);
        json.put("прибыльныхСделок", winningTrades);
        json.put("убыточныхСделок", losingTrades);

        ArrayNode tradesArray = mapper.createArrayNode();
        for (TradeClosedEvent trade : trades) {
            ObjectNode tradeNode = mapper.createObjectNode();
            tradeNode.put("ид", trade.getTradeId());
            tradeNode.put("дата", trade.getMarketDate());
            tradeNode.put("время", trade.getMarketTime());
            tradeNode.put("тикер", trade.getSymbol());
            tradeNode.put("тип", trade.getPositionType());
            tradeNode.put("ценаВхода", trade.getEntryPrice());
            tradeNode.put("ценаВыхода", trade.getExitPrice());
            tradeNode.put("прибыль", trade.getProfit());
            tradeNode.put("прибыльПроцент", trade.getProfitPercent());
            tradeNode.put("причина", trade.getCloseReason());
            tradeNode.put("времяВхода", trade.getEntryTime());
            tradeNode.put("времяВыхода", trade.getExitTime());
            tradesArray.add(tradeNode);
        }
        json.set("сделки", tradesArray);

        return json.toString();
    }
}