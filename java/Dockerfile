# Agent Retry Lab — Java service image (transaction service + gateway).
#
# Base-image choice: maven:3.9-eclipse-temurin-17 for the build stage and
# eclipse-temurin:17-jre for runtime. This matches the experiment design
# (Spring Boot 3.3.5 / Java 17, same stack as the topic-1 ingestion lab)
# so the dedup and audit-verification patterns transfer directly.
# The jar is built with tests skipped here; tests run in CI / locally
# via `mvn test`, not inside the image build.
#
# Build context is ./java (see docker-compose.yml), so pom.xml and src/
# are copied from the context root.
# NOTE: this file is only written here — it is NOT built by this task.

FROM maven:3.9-eclipse-temurin-17 AS build
WORKDIR /build
COPY pom.xml .
COPY src ./src
RUN mvn -q package -DskipTests

FROM eclipse-temurin:17-jre
WORKDIR /app
COPY --from=build /build/target/*.jar app.jar
EXPOSE 8080
ENTRYPOINT ["java", "-jar", "/app/app.jar"]
