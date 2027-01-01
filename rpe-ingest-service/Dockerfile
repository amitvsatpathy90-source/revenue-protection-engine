# Multi-stage: self-contained build, pinned bases (no :latest, infra rule)
FROM maven:3.9.9-eclipse-temurin-21 AS build
WORKDIR /build
COPY pom.xml .
RUN mvn -q -B dependency:go-offline
COPY src ./src
RUN mvn -q -B package -DskipTests

FROM eclipse-temurin:21.0.7_6-jre
WORKDIR /app
COPY --from=build /build/target/rpe-ingest-service-*.jar app.jar
# Non-root even outside k8s (docker run, ECS)
USER 1000:1000
# 8084 webhook (public), 9084 management (ADR-19, never publish)
EXPOSE 8084 9084
ENV JAVA_TOOL_OPTIONS="-XX:MaxRAMPercentage=75"
ENTRYPOINT ["java", "-jar", "app.jar"]
