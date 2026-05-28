package com.example.quote_service.streams;

import org.apache.kafka.common.serialization.Serdes;
import org.apache.kafka.streams.KafkaStreams;
import org.apache.kafka.streams.StreamsBuilder;
import org.apache.kafka.streams.StreamsConfig;
import org.apache.kafka.streams.kstream.Consumed;
import org.apache.kafka.streams.kstream.KStream;
import org.apache.kafka.streams.kstream.Produced;
import org.springframework.stereotype.Component;

import jakarta.annotation.PostConstruct;
import jakarta.annotation.PreDestroy;
import java.util.Properties;

//@Component
public class SberFilterStream {

    private KafkaStreams streams;

    @PostConstruct
    public void init() {
        Properties props = new Properties();
        props.put(StreamsConfig.APPLICATION_ID_CONFIG, "sber-filter-stream");
        props.put(StreamsConfig.BOOTSTRAP_SERVERS_CONFIG, "localhost:9092");
        props.put(StreamsConfig.DEFAULT_KEY_SERDE_CLASS_CONFIG, Serdes.String().getClass());
        props.put(StreamsConfig.DEFAULT_VALUE_SERDE_CLASS_CONFIG, Serdes.String().getClass());

        StreamsBuilder builder = new StreamsBuilder();

        // Читаем из топика quotes
        KStream<String, String> source = builder.stream("quotes",
                Consumed.with(Serdes.String(), Serdes.String()));

        // Фильтруем только SBER
        KStream<String, String> sberOnly = source.filter(
                (key, value) -> "SBER".equals(key)
        );

        // Пишем в новый топик quotes-sber
        sberOnly.to("quotes-sber",
                Produced.with(Serdes.String(), Serdes.String()));

        // Также выводим в консоль (для отладки)
        sberOnly.foreach((key, value) ->
                System.out.println("🏦 SBER: " + value)
        );

        streams = new KafkaStreams(builder.build(), props);
        streams.start();

        System.out.println("🏦 Sber Filter Stream started. Listening for SBER only...");
    }

    @PreDestroy
    public void destroy() {
        if (streams != null) {
            streams.close();
            System.out.println("🏦 Sber Filter Stream closed.");
        }
    }
}