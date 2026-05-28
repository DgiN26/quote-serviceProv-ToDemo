package NeApiGateWay.service;

import NeApiGateWay.logging.Logger;
import org.apache.kafka.clients.admin.AdminClient;
import org.apache.kafka.clients.admin.NewTopic;
import org.springframework.stereotype.Service;

import java.util.Collections;
import java.util.Set;
import java.util.concurrent.TimeUnit;

@Service
public class TopicManager {

    private final Logger log = Logger.getLogger(TopicManager.class);
    private final AdminClient adminClient;

    private static final int DEFAULT_PARTITIONS = 1;
    private static final short DEFAULT_REPLICATION = 1;

    public TopicManager(AdminClient adminClient) {
        this.adminClient = adminClient;
    }

    /**
     * Создаёт топик если он не существует.
     */
    public void createTopicIfNotExists(String topicName) {
        try {
            Set<String> existingTopics = adminClient.listTopics().names().get(10, TimeUnit.SECONDS);

            if (!existingTopics.contains(topicName)) {
                log.info("📝 Создание топика: {} (partitions={}, replication={})",
                        topicName, DEFAULT_PARTITIONS, DEFAULT_REPLICATION);
                NewTopic newTopic = new NewTopic(topicName, DEFAULT_PARTITIONS, DEFAULT_REPLICATION);
                adminClient.createTopics(Collections.singletonList(newTopic)).all().get(10, TimeUnit.SECONDS);
                log.success("Топик создан: {}", topicName);
                Thread.sleep(2000); // ждём распространения метаданных
            } else {
                log.info("   ✅ Топик уже существует: {}", topicName);
            }
        } catch (Exception e) {
            log.warning("Ошибка при создании топика {}: {}", topicName, e.getMessage());
        }
    }

    /**
     * Удаляет топик по имени.
     */
    public void deleteTopic(String topicName) {
        try {
            Set<String> existingTopics = adminClient.listTopics().names().get(10, TimeUnit.SECONDS);

            if (existingTopics.contains(topicName)) {
                log.info("🗑️  Удаление топика: {}", topicName);
                adminClient.deleteTopics(Collections.singletonList(topicName)).all().get(10, TimeUnit.SECONDS);
                log.success("Топик удалён: {}", topicName);
                Thread.sleep(2000); // ждём завершения удаления
            } else {
                log.info("   ℹ️  Топик не существует, удаление не требуется: {}", topicName);
            }
        } catch (Exception e) {
            log.warning("Ошибка при удалении топика {}: {}", topicName, e.getMessage());
        }
    }

    /**
     * Пересоздаёт топик (удаляет старый и создаёт новый).
     */
    public void recreateTopic(String topicName) {
        log.info("🔄 Пересоздание топика: {}", topicName);
        deleteTopic(topicName);
        createTopicIfNotExists(topicName);
    }
}