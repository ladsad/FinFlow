# Developer Onboarding Guide

## Local Environment Setup

### Prerequisites
1. **Java 21**: Install JDK 21 (Eclipse Temurin or Corretto).
2. **Maven 3.9+**: For building the project.
3. **Docker Desktop / Engine**: Required for Testcontainers and local integration testing.
4. **Git**: For version control.

### Building the Project
Navigate to the root directory and build the entire multi-module project:
```bash
mvn clean install -DskipTests
```

### Running Tests
The project relies heavily on **Testcontainers**. Ensure Docker is running.
```bash
# Run all unit and integration tests, and enforce JaCoCo coverage
mvn clean verify
```
*Note: The build will fail if code coverage drops below 80%.*

## Running Services Locally

### 1. Start Infrastructure
Start Kafka, Postgres, Jaeger, and ELK:
```bash
docker compose up -d kafka postgres jaeger elasticsearch logstash kibana
```

### 2. Start Application Services
You can run them via Docker Compose:
```bash
docker compose up -d transaction-service ledger-service
```
**OR** run them locally via Maven for easier debugging (requires infrastructure to be up):
```bash
mvn spring-boot:run -pl transaction-service
mvn spring-boot:run -pl ledger-service
```

## Debugging Guide

### Common Issues
- **Kafka connection refused**: Ensure `kafka-init` container ran successfully. Check logs: `docker compose logs kafka-init`.
- **Testcontainers hanging**: Ensure Docker daemon is accessible and has enough resources (4GB+ RAM allocated).
- **Postgres auth failure**: Local variables in `docker-compose.yml` dictate `finflow_user`/`finflow_password`. Ensure no conflicting local Postgres instance is running on port 5432.

### Local Observability
- **Logs**: Run `docker compose logs -f transaction-service` or view in Kibana at `http://localhost:5601`.
- **Traces**: View HTTP to Kafka tracing in Jaeger at `http://localhost:16686`.
