# syntax=docker/dockerfile:1

# ---- build stage: compile + package (no local JDK needed) -------------------
FROM maven:3.9-eclipse-temurin-21 AS build
WORKDIR /build
# Cache dependencies first for faster incremental builds.
COPY pom.xml .
RUN mvn -q -B -Dmaven.test.skip=true dependency:go-offline
COPY src ./src
RUN mvn -q -B -Dmaven.test.skip=true clean package

# ---- runtime stage: slim JRE, non-root ------------------------------------
FROM eclipse-temurin:21-jre-jammy
WORKDIR /app
RUN apt-get update \
 && apt-get install -y --no-install-recommends wget \
 && rm -rf /var/lib/apt/lists/* \
 && useradd --system --uid 10001 --home /app sluice
COPY --from=build /build/target/gateway-core-*.jar /app/app.jar
USER sluice
EXPOSE 8080
ENTRYPOINT ["java", "-XX:MaxRAMPercentage=75.0", "-jar", "/app/app.jar"]
