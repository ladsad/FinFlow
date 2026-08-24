# Project: FinFlow

FinFlow is a distributed, event-driven transaction processing system built with Java 21 and Spring Boot 3. Two microservices (`transaction-service` and `ledger-service`) communicate asynchronously over Apache Kafka (KRaft mode) with PostgreSQL persistence, OpenTelemetry/Micrometer distributed tracing to Jaeger, centralized Logback JSON logging to the ELK stack, Kubernetes manifests, and full automated testing (JUnit 5, Mockito, Testcontainers, JaCoCo >=80%, k6 load testing, and GitHub Actions CI).

---

## Architecture

```
                                  +---------------------------------------------+
                                  |                   JAEGER                    |
                                  |         (Distributed Tracing OTLP/UI)       |
                                  +----------------------+----------------------+
                                                         ^
                                            OTLP/Zipkin  | (Spans with traceId)
                                                         |
+---------------------+     POST /transactions      +----+---------------+      Kafka Topic:       +---------------------+
|                     | --------------------------> |                    | 'transactions.created'  |                     |
|     HTTP Client     |  X-Correlation-ID: <uuid>   |transaction-service | ----------------------> |   ledger-service    |
|   (or k6 load test) | <-------------------------- |    (Port 8080)     |                         |     (Port 8081)     |
|                     |     202 Accepted (id)       +----+---------------+                         +----------+----------+
+---------------------+                                  |                                                 |
                                                         |                                                 |
                                                         | JSON Logs                                       | JSON Logs
                                                         | (traceId, spanId, correlationId)                | (traceId, spanId)
                                                         v                                                 v
                                                +--------+-------------------------------------------------+------+
                                                |                            LOGSTASH                             |
                                                |                       (Port 5000 / TCP)                         |
                                                +---------------------------------+-------------------------------+
                                                                                  |
                                                                                  v
                                                                        +---------+----------+
                                                                        |   ELASTICSEARCH    |
                                                                        |    (Port 9200)     |
                                                                        +---------+----------+
                                                                                  |
                                                                                  v
                                                                        +---------+----------+
                                                                        |       KIBANA       |
                                                                        |    (Port 5601)     |
                                                                        +--------------------+
```

### Core Components
1. **`common`**: Shared Maven module with domain DTOs, Enums, and Kafka Event Records.
2. **`transaction-service`**:
   - `POST /transactions`: Ingests transactions, validates payload, records status `PENDING` in local store, emits `TransactionCreatedEvent` to Kafka topic `transactions.created`, returns `202 Accepted`.
   - `GET /transactions/{id}`: Returns real-time status of transaction.
   - Kafka consumer on `transactions.processed`: Updates local store status to `PROCESSED` or `REJECTED`.
3. **`ledger-service`**:
   - Kafka consumer on `transactions.created`.
   - Business Validation Engine:
     - Reject if `amount <= 0`.
     - Reject if `amount > 10000.00`.
     - Reject if >5 transactions from same `accountId` within a 60s sliding window.
   - PostgreSQL persistence via Spring Data JPA (`LedgerEntry` in `ledger_entries` table).
   - Kafka producer: Emits `TransactionProcessedEvent` to `transactions.processed`.
4. **Observability & Logging**:
   - Micrometer Tracing with Brave/OTel bridge propagating traceparent and correlation IDs across HTTP and Kafka headers.
   - Logback JSON logging streaming to Logstash on TCP 5000 and Elasticsearch/Kibana.
5. **Containerization & Orchestration**:
   - Multi-stage layered Dockerfiles.
   - `docker-compose.yml` (Kafka KRaft, Postgres, Jaeger, Elasticsearch, Logstash, Kibana, services).
   - Declarative Kubernetes manifests in `k8s/`.
6. **Testing & CI/CD**:
   - Unit tests (JUnit 5 + Mockito).
   - Integration tests (Testcontainers for Kafka & PostgreSQL).
   - JaCoCo coverage enforcement (>= 80% line and branch).
   - k6 load testing script in `load-test/`.
   - GitHub Actions CI in `.github/workflows/ci.yml`.

---

## Feature Inventory

| # | Feature | Description | Milestone | Source |
|---|---------|-------------|-----------|--------|
| 1 | Parent Maven & Common Module | Multi-module Maven setup with Java 21, Spring Boot 3, shared DTOs, Enums, and Kafka Events | M1 | ORIGINAL_REQUEST R1 |
| 2 | Git Initialization & Atomic Commits | Initialize git repository and enforce atomic conventional commit messages | M1 | ORIGINAL_REQUEST R6 |
| 3 | Transaction Ingestion REST API | `POST /transactions` with payload validation, returning 202 Accepted | M2 | ORIGINAL_REQUEST R1 |
| 4 | Transaction Query REST API | `GET /transactions/{id}` returning status from local store | M2 | ORIGINAL_REQUEST R1 |
| 5 | Kafka Event Publishing (`transactions.created`) | `transaction-service` publishes validated transactions to Kafka | M2 | ORIGINAL_REQUEST R1 |
| 6 | Kafka Event Consumption (`transactions.created`) | `ledger-service` consumes incoming transactions for ledger processing | M2 | ORIGINAL_REQUEST R1 |
| 7 | Ledger Validation & Rejection Engine | Evaluates `amount <= 0`, `amount > 10000`, and >5 tx/60s rate limit | M2 | ORIGINAL_REQUEST R1 |
| 8 | PostgreSQL Persistence | `ledger-service` persists ledger entries to PostgreSQL via Spring Data JPA | M2 | ORIGINAL_REQUEST R1 |
| 9 | Kafka Outcome Publishing (`transactions.processed`) | `ledger-service` publishes outcome (`PROCESSED`/`REJECTED`) to Kafka | M2 | ORIGINAL_REQUEST R1 |
| 10 | Status Store Synchronization | `transaction-service` consumes `transactions.processed` and updates local store | M2 | ORIGINAL_REQUEST R1 |
| 11 | Distributed Tracing Propagation | Micrometer/OTel trace context propagation across HTTP and Kafka to Jaeger | M2 | ORIGINAL_REQUEST R3 |
| 12 | Centralized JSON Logging | Logback JSON encoder with traceId, spanId, correlationId to ELK stack | M2 | ORIGINAL_REQUEST R3 |
| 13 | Multi-Stage Dockerfiles | Layered multi-stage Dockerfiles for both services | M3 | ORIGINAL_REQUEST R2 |
| 14 | Docker Compose Infrastructure | `docker-compose.yml` with Kafka KRaft, Postgres, Jaeger, ELK, and services | M3 | ORIGINAL_REQUEST R2 |
| 15 | Kubernetes Manifests | Deployments, Services, ConfigMaps, Secrets, Probes, Resource Limits in `k8s/` | M3 | ORIGINAL_REQUEST R2 |
| 16 | Unit Testing Suite | Unit tests with JUnit 5 and Mockito for controllers, validation, and rules | M4 | ORIGINAL_REQUEST R4 |
| 17 | Testcontainers Integration Tests | Integration tests running real Kafka and PostgreSQL containers | M4 | ORIGINAL_REQUEST R4 |
| 18 | JaCoCo Coverage Enforcement | Maven JaCoCo plugin enforcing >= 80% line and branch coverage on verify | M4 | ORIGINAL_REQUEST R4 |
| 19 | k6 Concurrency & Latency Load Test | Dynamic k6 script measuring p50/p95/p99 latency percentiles in `load-test/` | M4 | ORIGINAL_REQUEST R5 |
| 20 | GitHub Actions CI Workflow | `.github/workflows/ci.yml` running build, test, JaCoCo, and image builds | M5 | ORIGINAL_REQUEST R5 |
| 21 | Architectural Documentation & README | Comprehensive `README.md` with ASCII/Mermaid diagrams, setup, curl, and RCA | M5 | ORIGINAL_REQUEST R6 |
| 22 | Timeline & Milestone Docs | Continuous tracking of progress, architectural decisions, and milestones in `docs/timeline.md` | M1 | ORIGINAL_REQUEST Follow-up |


---

## Milestones

| # | Name | Scope | Dependencies | Status |
|---|------|-------|-------------|--------|
| 1 | **M1: Foundation & Common Domain** | Root Maven POM, common module (DTOs, Enums, Events), Git repo init | none | IN_PROGRESS |
| 2 | **M2: Microservices & Observability** | `transaction-service`, `ledger-service`, domain logic, Kafka, Postgres, Tracing, JSON Logging | M1 | PLANNED |
| 3 | **M3: Containerization & Orchestration** | Multi-stage Dockerfiles, `docker-compose.yml` (KRaft, Postgres, Jaeger, ELK), `k8s/` manifests | M2 | PLANNED |
| 4 | **M4: Automated Testing & Load Testing** | Unit tests, Testcontainers integration tests, JaCoCo >= 80% check, k6 load test script | M2, M3 | PLANNED |
| 5 | **M5: CI/CD, Documentation & Final Audit** | GitHub Actions CI (`.github/workflows/ci.yml`), `README.md`, full verification, final git commits | M1, M2, M3, M4 | PLANNED |

---

## Interface Contracts

### 1. `POST /transactions` (HTTP Ingestion)
- **Method**: `POST`
- **Path**: `/transactions`
- **Headers**: `Content-Type: application/json`, `X-Correlation-ID: <optional-uuid>`
- **Request Body**:
  ```json
  {
    "id": "550e8400-e29b-41d4-a716-446655440000",
    "accountId": "ACC-12345",
    "amount": 150.00,
    "currency": "USD",
    "type": "DEBIT",
    "timestamp": "2026-08-24T10:45:00Z",
    "status": "PENDING"
  }
  ```
- **Responses**:
  - `202 Accepted`: Returns created transaction with status `PENDING`
  - `400 Bad Request`: Payload validation errors (invalid UUID, blank account, non-positive amount, invalid currency)
  - `409 Conflict`: Duplicate transaction ID

### 2. `GET /transactions/{id}` (HTTP Query)
- **Method**: `GET`
- **Path**: `/transactions/{id}`
- **Responses**:
  - `200 OK`: `TransactionResponse` with current status (`PENDING`, `PROCESSED`, or `REJECTED`)
  - `404 Not Found`: Transaction ID not found

### 3. Kafka Event: `transactions.created`
- **Topic**: `transactions.created`
- **Key**: `accountId` (String)
- **Value**: JSON serialized `TransactionCreatedEvent`
- **Headers**: `traceparent`, `b3`, `X-Correlation-ID`

### 4. Kafka Event: `transactions.processed`
- **Topic**: `transactions.processed`
- **Key**: `accountId` or `id` (String)
- **Value**: JSON serialized `TransactionProcessedEvent`
- **Headers**: `traceparent`, `b3`, `X-Correlation-ID`

---

## Code Layout

```
FinFlow/
├── pom.xml                                   # Root Maven Parent POM
├── .gitignore                                # Git ignore file
├── README.md                                 # Comprehensive Documentation
├── .github/
│   └── workflows/
│       └── ci.yml                            # GitHub Actions CI Workflow
├── common/
│   ├── pom.xml
│   └── src/main/java/com/finflow/common/
│       ├── dto/
│       ├── enums/
│       └── events/
├── transaction-service/
│   ├── pom.xml
│   ├── Dockerfile
│   └── src/
│       ├── main/java/com/finflow/transaction/
│       │   ├── config/
│       │   ├── controller/
│       │   ├── exception/
│       │   ├── kafka/
│       │   ├── model/
│       │   └── service/
│       ├── main/resources/
│       │   ├── application.yml
│       │   └── logback-spring.xml
│       └── test/java/com/finflow/transaction/
├── ledger-service/
│   ├── pom.xml
│   ├── Dockerfile
│   └── src/
│       ├── main/java/com/finflow/ledger/
│       │   ├── config/
│       │   ├── entity/
│       │   ├── kafka/
│       │   ├── ratelimit/
│       │   ├── repository/
│       │   └── service/
│       ├── main/resources/
│       │   ├── application.yml
│       │   └── logback-spring.xml
│       └── test/java/com/finflow/ledger/
├── docker/
│   ├── postgres/
│   │   └── init.sql
│   └── logstash/
│       └── logstash.conf
├── docker-compose.yml
├── k8s/
│   ├── 00-namespace.yaml
│   ├── 01-configmap.yaml
│   ├── 02-secret.yaml
│   ├── 10-postgres.yaml
│   ├── 11-kafka.yaml
│   ├── 12-jaeger.yaml
│   ├── 13-elk.yaml
│   ├── 20-transaction-service.yaml
│   └── 21-ledger-service.yaml
└── load-test/
    └── k6-transactions-test.js
```
