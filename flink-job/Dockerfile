# ── Build stage ──────────────────────────────────────────────────────────────
FROM maven:3.9-eclipse-temurin-21 AS build

WORKDIR /app

# Fetch dependencies before copying source so that Maven's layer cache
# is only invalidated when pom.xml changes, not on every source edit.
COPY pom.xml .
RUN mvn dependency:go-offline -q

COPY src ./src
RUN mvn package -DskipTests -q

# ── Runtime stage ─────────────────────────────────────────────────────────────
# We use a slim JRE image with curl and python3 for the submission script.
# The Flink runtime itself runs in separate jobmanager/taskmanager containers;
# this container's only job is to upload and submit the JAR, then exit.
FROM eclipse-temurin:21-jre

RUN apt-get update \
    && apt-get install -y --no-install-recommends curl python3 \
    && rm -rf /var/lib/apt/lists/*

WORKDIR /app

COPY --from=build /app/target/flink-job-1.0.0.jar aml-flink-job.jar
COPY submit-job.sh submit-job.sh
RUN chmod +x submit-job.sh

ENTRYPOINT ["./submit-job.sh"]
