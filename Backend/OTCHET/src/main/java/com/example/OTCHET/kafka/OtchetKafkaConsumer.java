package com.example.OTCHET.kafka;

import com.example.OTCHET.model.PortfolioSnapshotEvent;
import com.example.OTCHET.model.TradeClosedEvent;
import com.example.OTCHET.timeline.SimulationTimeline;
import com.fasterxml.jackson.databind.ObjectMapper;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.kafka.annotation.KafkaListener;
import org.springframework.stereotype.Component;

@Component
public class OtchetKafkaConsumer {

    private static final Logger log = LoggerFactory.getLogger(OtchetKafkaConsumer.class);

    private final SimulationTimeline timeline;
    private final ObjectMapper mapper = new ObjectMapper();

    private int loadedCount = 0;
    private int tradeCount = 0;
    private int snapshotCount = 0;
    private int openCount = 0;

    public OtchetKafkaConsumer(SimulationTimeline timeline) {
        this.timeline = timeline;
        System.out.println("🔥 OtchetKafkaConsumer СОЗДАН и готов к работе!");
    }

    @KafkaListener(topicPattern = ".*_otchet$", groupId = "otchet-consumer")
    public void consume(ConsumerRecord<String, String> record) {
        try {
            String topic = record.topic();
            String value = record.value();

            String userId = topic.replace("_otchet", "");
            String type = extractType(value);
            String strategy = extractStrategy(value);

            switch (type) {
                case "TRADE_CLOSED":
                    TradeClosedEvent tradeEvent = mapper.readValue(value, TradeClosedEvent.class);
                    timeline.addTradeClosed(userId, strategy, tradeEvent);
                    tradeCount++;
                    loadedCount++;
                    if (loadedCount % 100 == 0) {
                        System.out.println("📊 ЗАГРУЖЕНО: " + loadedCount + " событий (TRADE=" + tradeCount
                                + ", SNAPSHOT=" + snapshotCount + ", OPEN=" + openCount + ") последнее: TRADE_CLOSED "
                                + tradeEvent.getSymbol() + " " + tradeEvent.getMarketDate());
                    }
                    break;

                case "PORTFOLIO_SNAPSHOT":
                    PortfolioSnapshotEvent snapshotEvent = mapper.readValue(value, PortfolioSnapshotEvent.class);
                    timeline.addPortfolioSnapshot(userId, strategy, snapshotEvent);
                    snapshotCount++;
                    loadedCount++;
                    if (loadedCount % 100 == 0) {
                        System.out.println("📈 ЗАГРУЖЕНО: " + loadedCount + " событий (TRADE=" + tradeCount
                                + ", SNAPSHOT=" + snapshotCount + ", OPEN=" + openCount + ") последнее: PORTFOLIO_SNAPSHOT "
                                + snapshotEvent.getMarketDate() + " capital=" + snapshotEvent.getTotalCapital());
                    }
                    break;

                case "OPEN_POSITION":
                    openCount++;
                    loadedCount++;
                    if (loadedCount % 1000 == 0) {
                        System.out.println("📂 ЗАГРУЖЕНО: " + loadedCount + " событий (OPEN_POSITION: " + openCount + ")");
                    }
                    break;

                default:
                    System.out.println("⚠️ Неизвестный тип события: " + type);
                    log.debug("Неизвестный тип события: {}", type);
            }

        } catch (Exception e) {
            System.err.println("❌ ОШИБКА при обработке сообщения: " + e.getMessage());
            e.printStackTrace();
        }
    }

    private String extractType(String json) {
        try {
            int typeIndex = json.indexOf("\"type\":\"");
            if (typeIndex < 0) return "UNKNOWN";
            int start = typeIndex + 8;
            int end = json.indexOf("\"", start);
            return json.substring(start, end);
        } catch (Exception e) {
            return "UNKNOWN";
        }
    }

    private String extractStrategy(String json) {
        try {
            int strategyIndex = json.indexOf("\"strategy\":\"");
            if (strategyIndex < 0) return "default";
            int start = strategyIndex + 12;
            int end = json.indexOf("\"", start);
            return json.substring(start, end);
        } catch (Exception e) {
            return "default";
        }
    }
}