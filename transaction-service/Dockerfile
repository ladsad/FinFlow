# ==============================================================================
# FinFlow :: Transaction Service Dockerfile
# Multi-stage build with Spring Boot 3 layered jar extraction
# ==============================================================================

# ------------------------------------------------------------------------------
# Stage 1: Layer Extractor
# ------------------------------------------------------------------------------
FROM eclipse-temurin:21-jre-alpine AS extractor
WORKDIR /extracted

# Accept pre-built jar from maven build
ARG JAR_FILE=target/transaction-service-1.0.0-SNAPSHOT.jar
COPY ${JAR_FILE} app.jar

# Extract Spring Boot 3 layered jar
RUN java -Djarmode=layertools -jar app.jar extract

# ------------------------------------------------------------------------------
# Stage 2: Hardened Minimal Production Runtime
# ------------------------------------------------------------------------------
FROM eclipse-temurin:21-jre-alpine AS runtime

LABEL maintainer="FinFlow Engineering Team" \
      service="transaction-service" \
      description="Edge REST Transaction Ingestion & Local Store Microservice"

# Install curl for Actuator healthcheck and tzdata for timezone support
RUN apk add --no-cache curl tzdata && \
    addgroup -g 10001 -S appgroup && \
    adduser -u 10001 -S appuser -G appgroup -s /sbin/nologin

WORKDIR /app

# Copy extracted layers in order of least frequent change to most frequent change
COPY --from=extractor --chown=appuser:appgroup /extracted/dependencies/ ./
COPY --from=extractor --chown=appuser:appgroup /extracted/spring-boot-loader/ ./
COPY --from=extractor --chown=appuser:appgroup /extracted/snapshot-dependencies/ ./
COPY --from=extractor --chown=appuser:appgroup /extracted/application/ ./

# Switch to unprivileged non-root user
USER 10001:10001

# Container environment configuration
ENV JAVA_TOOL_OPTIONS="-XX:+UseG1GC -XX:MaxRAMPercentage=75.0 -XX:InitialRAMPercentage=50.0 -XX:MinRAMPercentage=50.0 -XX:+ExitOnOutOfMemoryError -XX:+UseStringDeduplication -Djava.security.egd=file:/dev/./urandom -Djava.awt.headless=true -Dfile.encoding=UTF-8 -Dsun.jnu.encoding=UTF-8" \
    SPRING_PROFILES_ACTIVE="docker" \
    SERVER_PORT=8080

# Expose HTTP port
EXPOSE 8080

# In-container health check using Spring Boot Actuator readiness probe
HEALTHCHECK --interval=15s --timeout=5s --start-period=30s --retries=3 \
  CMD curl -f http://localhost:8080/actuator/health/readiness || exit 1

# Launch using Spring Boot 3.2+ JarLauncher
ENTRYPOINT ["java", "org.springframework.boot.loader.launch.JarLauncher"]
