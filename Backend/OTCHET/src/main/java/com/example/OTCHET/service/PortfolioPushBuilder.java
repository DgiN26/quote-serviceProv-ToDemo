package com.example.OTCHET.service;

import com.example.OTCHET.model.PortfolioSnapshotEvent;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.databind.node.ObjectNode;
import org.springframework.stereotype.Component;

@Component
public class PortfolioPushBuilder {

    private final ObjectMapper mapper = new ObjectMapper();

    /**
     * Строит Push 1: ОБНОВЛЕНИЕ_ПОРТФЕЛЯ
     */
    public String buildPortfolioUpdate(String marketDate, PortfolioSnapshotEvent snapshot,
                                       int totalTrades, int dayNumber) {
        ObjectNode json = mapper.createObjectNode();
        json.put("тип", "ОБНОВЛЕНИЕ_ПОРТФЕЛЯ");
        json.put("дата", marketDate);
        json.put("торговыйДень", dayNumber);
        json.put("свободныйКапитал", snapshot.getFreeCapital());
        json.put("капиталВАкциях", snapshot.getStockCapital());
        json.put("общийКапитал", snapshot.getTotalCapital());
        json.put("открытыхПозиций", snapshot.getOpenPositionsCount());
        json.put("прибыльЗаДень", snapshot.getDayPnl());
        json.put("общаяПрибыль", snapshot.getTotalPnl());
        json.put("общаяПрибыльПроцент", snapshot.getTotalPnlPercent());
        json.put("всегоСделок", totalTrades);
        return json.toString();
    }
}