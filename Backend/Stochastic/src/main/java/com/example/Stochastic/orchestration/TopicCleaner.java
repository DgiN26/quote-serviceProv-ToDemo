package com.example.Stochastic.orchestration;

import org.apache.kafka.clients.admin.AdminClient;
import org.apache.kafka.clients.admin.AdminClientConfig;

import java.util.Collections;
import java.util.Properties;
import java.util.Set;
import java.util.concurrent.TimeUnit;

/**
 * Утилита для удаления топиков Kafka.
 */
public class TopicCleaner {

    private final String bootstrapServers;

    public TopicCleaner(String bootstrapServers) {
        this.bootstrapServers = bootstrapServers;
    }

    /**
     * Удаляет топик если он существует.
     */
    public void deleteTopic(String topicName) {
        Properties props = new Properties();
        props.put(AdminClientConfig.BOOTSTRAP_SERVERS_CONFIG, bootstrapServers);

        try (AdminClient admin = AdminClient.create(props)) {
            Set<String> existingTopics = admin.listTopics().names().get(10, TimeUnit.SECONDS);

            if (existingTopics.contains(topicName)) {
                System.out.println("   🗑️  Удаление топика: " + topicName);
                admin.deleteTopics(Collections.singletonList(topicName)).all().get(10, TimeUnit.SECONDS);
                System.out.println("   ✅ Топик удалён: " + topicName);
                Thread.sleep(2000); // ждём завершения удаления
            } else {
                System.out.println("   ℹ️  Топик не существует, пропускаем: " + topicName);
            }
        } catch (Exception e) {
            System.err.println("   ⚠️ Ошибка при удалении топика " + topicName + ": " + e.getMessage());
        }
    }
}