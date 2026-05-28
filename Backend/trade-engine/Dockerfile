FROM eclipse-temurin:17-jre

WORKDIR /app
COPY target/trade-engine.jar app.jar

ENV KAFKA_BOOTSTRAP_SERVERS=kafka:9092 \
    KAFKA_PARTITIONS=600

ENTRYPOINT ["java", "-Xmx1G", "-Xms512M", "-jar", "/app/app.jar"]