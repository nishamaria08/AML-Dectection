# ── Build stage ──────────────────────────────────────────────────────────────
FROM maven:3.9-eclipse-temurin-21 AS build

WORKDIR /app

COPY pom.xml .
RUN mvn dependency:go-offline -q

COPY src ./src
RUN mvn package -DskipTests -q

# ── Runtime stage ─────────────────────────────────────────────────────────────
FROM eclipse-temurin:21-jre

WORKDIR /app

COPY --from=build /app/target/*.jar app.jar

# These are overridden at runtime via docker-compose environment blocks
ENV KAFKA_BOOTSTRAP_SERVERS=kafka:9092
ENV ANTHROPIC_API_KEY=

ENTRYPOINT ["java", "-jar", "app.jar"]
