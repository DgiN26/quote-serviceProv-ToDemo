// config/ProxyConfig.java
package com.example.quote_service.config;

import org.springframework.beans.factory.annotation.Value;
import org.springframework.context.annotation.Configuration;
import jakarta.annotation.PostConstruct;

//@Configuration
public class ProxyConfig {

    @Value("${proxy.enabled:false}")
    private boolean proxyEnabled;

    @Value("${proxy.host:}")
    private String proxyHost;

    @Value("${proxy.port:0}")
    private int proxyPort;

    @Value("${proxy.username:}")
    private String proxyUsername;

    @Value("${proxy.password:}")
    private String proxyPassword;

    @PostConstruct
    public void setupProxy() {
        if (!proxyEnabled) {
            System.out.println("🔓 Прокси НЕ используется");
            return;
        }

        System.setProperty("http.proxyHost", proxyHost);
        System.setProperty("http.proxyPort", String.valueOf(proxyPort));
        System.setProperty("https.proxyHost", proxyHost);
        System.setProperty("https.proxyPort", String.valueOf(proxyPort));

        if (proxyUsername != null && !proxyUsername.isEmpty()) {
            System.setProperty("http.proxyUser", proxyUsername);
            System.setProperty("http.proxyPassword", proxyPassword);
            System.setProperty("https.proxyUser", proxyUsername);
            System.setProperty("https.proxyPassword", proxyPassword);

            // Аутентификация для прокси
            java.net.Authenticator.setDefault(new java.net.Authenticator() {
                @Override
                protected java.net.PasswordAuthentication getPasswordAuthentication() {
                    return new java.net.PasswordAuthentication(proxyUsername, proxyPassword.toCharArray());
                }
            });
        }

        System.out.println("🔒 Прокси настроен: " + proxyHost + ":" + proxyPort);
    }
}