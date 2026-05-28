package NeApiGateWay.service;

import NeApiGateWay.config.KafkaConfig;
import NeApiGateWay.logging.Logger;
import NeApiGateWay.model.StrategyRequest;
import NeApiGateWay.model.ZapuskMessage;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.datatype.jsr310.JavaTimeModule;
import org.apache.kafka.clients.producer.KafkaProducer;
import org.apache.kafka.clients.producer.ProducerRecord;
import org.springframework.stereotype.Service;

@Service
public class StrategyDispatcher {

    private final Logger log = Logger.getLogger(StrategyDispatcher.class);
    private final KafkaConfig kafkaConfig;
    private final ObjectMapper objectMapper;

    private static final String ZAPUSK_TOPIC = "ZapuskStrategiy";

    public StrategyDispatcher(KafkaConfig kafkaConfig) {
        this.kafkaConfig = kafkaConfig;
        this.objectMapper = new ObjectMapper();
        this.objectMapper.registerModule(new JavaTimeModule());
    }

    /**
     * Публикует задание на запуск стратегии в топик ZapuskStrategiy.
     */
    public void dispatch(StrategyRequest request) {
        log.info("📤 Публикация задания в топик {}...", ZAPUSK_TOPIC);

        try {
            ZapuskMessage message = new ZapuskMessage(
                    request.getUserId(),
                    request.getStrategy(),
                    request.getParameters()
            );

            String messageJson = objectMapper.writeValueAsString(message);

            try (KafkaProducer<String, String> producer =
                         new KafkaProducer<>(kafkaConfig.createProducerProperties())) {

                ProducerRecord<String, String> record = new ProducerRecord<>(
                        ZAPUSK_TOPIC,
                        request.getUserId(),  // ключ = userId
                        messageJson
                );

                producer.send(record, (metadata, exception) -> {
                    if (exception != null) {
                        log.error("Ошибка при отправке задания: {}", exception.getMessage());
                    } else {
                        log.success("Задание опубликовано: partition={}, offset={}",
                                metadata.partition(), metadata.offset());
                    }
                });

                producer.flush();
            }

            log.info("   📋 Strategy:  {}", message.getStrategy());
            log.info("   👤 User ID:   {}", message.getUserId());
            log.info("   📊 Status:    {}", message.getStatus());
            log.info("   🕐 Timestamp: {}", message.getTimestamp());

        } catch (Exception e) {
            log.error("Ошибка при публикации задания: {}", e.getMessage(), e);
        }
    }
}