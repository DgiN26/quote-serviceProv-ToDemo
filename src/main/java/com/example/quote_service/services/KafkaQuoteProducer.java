package com.example.quote_service.services;

import com.example.quote_service.model.Quote;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.databind.node.ObjectNode;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.stereotype.Service;

//@Service
public class KafkaQuoteProducer {

    private static final Logger log = LoggerFactory.getLogger(KafkaQuoteProducer.class);
    private static final String TOPIC = "quotes";

    @Autowired
    private KafkaTemplate<String, String> kafkaTemplate;

    @Autowired
    private ObjectMapper objectMapper;

    public void sendQuote(Quote quote) {
        try {
            ObjectNode message = objectMapper.createObjectNode();
            message.put("symbol", quote.getSymbol());
            message.put("type", "REALTIME");
            message.put("source", "finnhub-websocket");
            message.put("price", quote.getPrice().toString());
            message.put("volume", quote.getVolume().toString());
            message.put("timestamp", quote.getTimestamp());

            if (quote.getBid() != null) message.put("bid", quote.getBid().toString());
            if (quote.getAsk() != null) message.put("ask", quote.getAsk().toString());

            String messageJson = objectMapper.writeValueAsString(message);

            kafkaTemplate.send(TOPIC, quote.getSymbol(), messageJson);
            log.debug("Sent to Kafka: {} @ {}", quote.getSymbol(), quote.getPrice());

        } catch (Exception e) {
            log.error("Failed to send quote to Kafka: {}", e.getMessage());
        }
    }
}