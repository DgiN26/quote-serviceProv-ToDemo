package com.example.Univers.config;

import org.springframework.data.redis.connection.Message;
import org.springframework.data.redis.connection.MessageListener;
import org.springframework.stereotype.Component;

@Component
public class RedisSubscriber implements MessageListener {

    @Override
    public void onMessage(Message message, byte[] pattern) {
        String channel = new String(message.getChannel());
        String body = new String(message.getBody());

        System.out.println("📡 Received from " + channel + ": " +
                (body.length() > 200 ? body.substring(0, 200) + "..." : body));

        // Здесь можно добавить обработку
        switch (channel) {
            case "signals":
                // обработка сигналов
                break;
            case "results":
                // обработка результатов
                break;
            case "events":
                // обработка событий
                break;
        }
    }
}