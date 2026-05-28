FROM eclipse-temurin:17-jre

WORKDIR /app
COPY target/aggregation-service-1.0.0.jar app.jar

ENTRYPOINT ["java", "-Xmx512M", "-Xms256M", "-jar", "/app/app.jar"]