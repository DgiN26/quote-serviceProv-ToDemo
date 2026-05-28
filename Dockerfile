# Dockerfile
FROM eclipse-temurin:17-jdk-alpine

WORKDIR /app

# Копируем jar файл (будет создан при mvn package)
COPY target/quote-service-*.jar app.jar

# Создаём папки для дампов (будут смонтированы из хоста)
RUN mkdir -p /app/moex_dumps /app/yahoo_dumps /app/yahoo_forex /app/logs

# Expose port
EXPOSE 8085

# Запускаем приложение
ENTRYPOINT ["java", "-jar", "/app/app.jar"]