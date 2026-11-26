# FinFlow — Distributed Event-Driven Transaction Processing System

[![CI/CD Pipeline](https://github.com/ladsad/FinFlow/actions/workflows/ci.yml/badge.svg)](https://github.com/ladsad/FinFlow/actions/workflows/ci.yml)
[![Java](https://img.shields.io/badge/Java-21-orange.svg)](https://openjdk.org/projects/jdk/21/)
[![Spring Boot](https://img.shields.io/badge/Spring%20Boot-3.3.2-brightgreen.svg)](https://spring.io/projects/spring-boot)
[![Kafka](https://img.shields.io/badge/Apache%20Kafka-3.7.0%20(KRaft)-black.svg)](https://kafka.apache.org/)
[![PostgreSQL](https://img.shields.io/badge/PostgreSQL-16-blue.svg)](https://www.postgresql.org/)
[![JaCoCo](https://img.shields.io/badge/Coverage->=80%25-green.svg)](#testing--code-coverage)

FinFlow is a production-grade, distributed, event-driven transaction processing platform built with Java 21, Spring Boot 3, and Apache Kafka in KRaft mode. Designed with financial domain guardrails, asynchronous decoupling, distributed tracing, and centralized structured logging.

---

## Architecture Overview

```mermaid
flowchart TD
    Client(["Client / API Gateway"])
    
    subgraph "Transaction Service (Port 8080)"
        TC["TransactionController<br>POST /transactions<br>GET /transactions/:id"]
        TS["TransactionService"]
        TP["Kafka Producer<br>transactions.created"]
        TC_Sub["Kafka Consumer<br>transactions.processed"]
        Store[("Local Concurrent<br>State Store")]
        
        TC --> TS
        TS --> TP
        TS --> Store
        TC_Sub --> Store
    end

    subgraph "Kafka Event Backbone (KRaft)"
        TopicCreated[["Topic: transactions.created<br>Partitioned by accountId"]]
        TopicProcessed[["Topic: transactions.processed<br>Partitioned by accountId"]]
        TopicDLT[["Topic: transactions.created.DLT<br>Poison-Pill Dead-Letter Topic"]]
    end

    subgraph "Ledger Service (Port 8081)"
        LC["Kafka Consumer<br>transactions.created"]
        VE["Validation Engine<br>• Amount bounds<br>• Velocity check"]
        RL["Sliding Window<br>Rate Limiter"]
        LS["LedgerService"]
        OR["OutboxRelay (@Scheduled)<br>FOR UPDATE SKIP LOCKED"]
        PG[("PostgreSQL 16<br>ledger_entries + outbox_events<br>(Flyway V1/V2, validate)")]
        
        LC --> VE
        VE --> RL
        VE --> LS
        LS -->|Single @Transactional| PG
        OR -->|Poll PENDING / Mark SENT| PG
    end

    subgraph "Observability Stack"
        Jaeger["Jaeger Tracing (Zipkin/OTLP)<br>UI: :16686 | Zipkin: :9411"]
        ELK["ELK Stack<br>Logstash :5000 | ES :9200 | Kibana :5601"]
    end

    Client -->|1. Submit Transaction| TC
    TP -->|2. Emit Event| TopicCreated
    TopicCreated -->|3. Consume Event| LC
    LC -.->|Deser Error / 3x Retry Exhausted| TopicDLT
    OR -->|4. Emit Outcome + __TypeId__| TopicProcessed
    TopicProcessed -->|5. Update Local Status| TC_Sub
    Client -->|6. Query Status| TC
    
    TS -.->|W3C / B3 Trace Context| Jaeger
    LS -.->|W3C / B3 Trace Context| Jaeger
    TS -.->|JSON Logs| ELK
    LS -.->|JSON Logs| ELK
```

### Business Rules & Domain Validation

| Rule | Description | Outcome |
| :--- | :--- | :--- |
| **Negative / Zero Amount** | Transaction `amount <= 0.00` | `REJECTED` (`Amount must be strictly greater than zero.`) |
| **Large / Suspicious Amount** | Transaction `amount > 10,000.00` | `REJECTED` (`Amount exceeds maximum transaction threshold of 10,000.00.`) |
| **Velocity Check (Rate Limit)** | Same `accountId` submits `> 5` transactions within `60 seconds` | `REJECTED` (`Rate limit exceeded: more than 5 transactions within 60s sliding window for account.`) |
| **Duplicate Transaction** | Same `id` already in local store (`transaction-service`) or PostgreSQL ledger (`ledger-service`) | `409 Conflict` at ingestion, or `REJECTED` (`Transaction with the specified ID already exists.`) in ledger |
| **Valid Transaction** | Positive amount `<= 10,000.00` within rate limits | `PROCESSED` (Persisted to PostgreSQL ledger) |

---

## Project Structure

```text
FinFlow/
├── pom.xml                               # Maven Multi-Module Parent POM
├── common/                               # Shared DTOs, Enums, and Kafka Event Records
├── transaction-service/                  # Ingestion API, Local Store, Producer & Consumer
│   ├── Dockerfile
│   └── src/
├── ledger-service/                       # Rejection Rules, Rate Limiter, JPA Persistence & Outbox
│   ├── Dockerfile
│   └── src/
│       └── main/resources/db/migration/  # Flyway schema migrations (V1, V2)
├── docker/                               # Infrastructure Configuration
│   └── logstash/logstash.conf            # JSON Logstash ingestion pipeline
├── docker-compose.yml                    # Full stack (Kafka KRaft, Postgres, Jaeger, ELK, Apps)
├── k8s/                                  # Production Kubernetes Declarative Manifests
├── load-test/                            # k6 Performance & Latency Benchmark Scripts
├── scripts/                              # Manifest validation utilities
├── docs/                                 # Technical Specifications, Runbooks, and Timeline Log
│   └── timeline.md
└── .github/workflows/                    # GitHub Actions CI/CD Pipeline
    └── ci.yml
```

---

## Quick Start (Docker Compose)

### Prerequisites
- Java 21 & Maven 3.9+ (to build the service JARs packaged by the Dockerfiles)
- Docker Engine 24+ & Docker Compose v2+
- 4GB+ available RAM

### 1. Build Artifacts & Launch the Stack

```bash
mvn clean package -DskipTests
docker compose up -d --build
```

### 2. Verify Health Status

```bash
# Check service health
curl http://localhost:8080/actuator/health
curl http://localhost:8081/actuator/health
```

### 3. Exposed Ports

| Component | Port | Description |
| :--- | :--- | :--- |
| `transaction-service` | `8080` | REST API (`/transactions`, `/actuator`) |
| `ledger-service` | `8081` | Actuator & Metrics (`/actuator`) |
| `kafka` | `9092`, `29092` | Kafka Broker (KRaft mode; `29092` host listener) |
| `postgres` | `5432` | PostgreSQL 16 (`finflow_db`) |
| `jaeger` | `16686`, `9411`, `4317`, `4318` | Distributed Tracing UI (`16686`), Zipkin (`9411`), OTLP (`4317`/`4318`) |
| `kibana` | `5601` | Centralized Log Aggregation UI |
| `elasticsearch` | `9200`, `9300` | Elasticsearch Engine |
| `logstash` | `5000`, `9600` | Logstash TCP/UDP (`5000`) & Monitoring API (`9600`) |

---

## Example Usage & Verification

### 1. Submit a Valid Transaction (`PROCESSED`)

```bash
curl -i -X POST http://localhost:8080/transactions \
  -H "Content-Type: application/json" \
  -d '{
    "id": "c3a2e5d8-7b91-4c12-9e8a-1a2b3c4d5e6f",
    "accountId": "ACC-USER-100",
    "amount": 250.00,
    "currency": "USD",
    "type": "DEBIT",
    "timestamp": "2026-08-24T10:00:00Z",
    "status": "PENDING"
  }'
```

**Response (`202 Accepted`):**
```json
{
  "id": "c3a2e5d8-7b91-4c12-9e8a-1a2b3c4d5e6f",
  "accountId": "ACC-USER-100",
  "amount": 250.00,
  "currency": "USD",
  "type": "DEBIT",
  "status": "PENDING",
  "timestamp": "2026-08-24T10:00:00Z"
}
```

### 2. Check Transaction Status

```bash
curl -s http://localhost:8080/transactions/c3a2e5d8-7b91-4c12-9e8a-1a2b3c4d5e6f
```

**Response (`200 OK`):**
```json
{
  "id": "c3a2e5d8-7b91-4c12-9e8a-1a2b3c4d5e6f",
  "accountId": "ACC-USER-100",
  "amount": 250.00,
  "currency": "USD",
  "type": "DEBIT",
  "status": "PROCESSED",
  "timestamp": "2026-08-24T10:00:00Z",
  "processedAt": "2026-11-17T18:41:37.335835479Z"
}
```

### 3. Submit a Suspicious / Large Transaction (`REJECTED`)

```bash
curl -i -X POST http://localhost:8080/transactions \
  -H "Content-Type: application/json" \
  -d '{
    "id": "f8abff63-5dfd-4d3c-8e09-5cc4fc5b8efd",
    "accountId": "ACC-USER-100",
    "amount": 15000.00,
    "currency": "USD",
    "type": "DEBIT",
    "timestamp": "2026-08-24T10:01:00Z",
    "status": "PENDING"
  }'
```

**Query Status:**
```bash
curl -s http://localhost:8080/transactions/f8abff63-5dfd-4d3c-8e09-5cc4fc5b8efd
```

**Response (`200 OK`):**
```json
{
  "id": "f8abff63-5dfd-4d3c-8e09-5cc4fc5b8efd",
  "accountId": "ACC-USER-100",
  "amount": 15000.00,
  "currency": "USD",
  "type": "DEBIT",
  "status": "REJECTED",
  "rejectionReason": "Amount exceeds maximum transaction threshold of 10,000.00.",
  "timestamp": "2026-08-24T10:01:00Z",
  "processedAt": "2026-11-17T18:41:39.200555775Z"
}
```

---

## Observability & Rapid RCA

### Distributed Tracing (Jaeger)
Open [http://localhost:16686](http://localhost:16686) in your browser:
1. Select service `transaction-service` or `ledger-service`.
2. Find traces spanning the HTTP controller → Kafka produce → Kafka consume → DB write → Kafka reply.
3. Inspect `traceId`, `spanId`, and latency bottlenecks.

### Centralized Logging & RCA (Kibana)
Services emit structured JSON logs to stdout via `LogstashEncoder` (`traceId`, `spanId`, `correlationId`, `accountId`, `service`), and Logstash is configured on TCP/UDP port `5000` to route logs to `finflow-logs-*` in Elasticsearch. Open [http://localhost:5601](http://localhost:5601) in your browser:
1. Navigate to **Discover** and select index pattern `finflow-logs-*`.
2. Filter logs by `traceId`, `correlationId`, `accountId`, or search the transaction ID in `message`:
   ```text
   message: "c3a2e5d8-7b91-4c12-9e8a-1a2b3c4d5e6f"
   ```
3. Correlate across services via `traceId` or `correlationId` to diagnose root cause in seconds.

---

## Kubernetes Deployment (`k8s/`)

Deploy the full stack to Minikube or Kind:

```bash
# 1. Apply namespace, configuration, and secrets
kubectl apply -f k8s/00-namespace.yaml
kubectl apply -f k8s/01-configmap.yaml
kubectl apply -f k8s/02-secret.yaml

# 2. Deploy infrastructure (Postgres, Kafka, Jaeger, ELK)
kubectl apply -f k8s/10-postgres.yaml
kubectl apply -f k8s/11-kafka.yaml
kubectl apply -f k8s/12-jaeger.yaml
kubectl apply -f k8s/13-elk.yaml

# 3. Deploy FinFlow microservices
kubectl apply -f k8s/20-transaction-service.yaml
kubectl apply -f k8s/21-ledger-service.yaml

# 4. Verify deployment
kubectl get pods -n finflow
```

---

## Load Testing (k6)

A parameterized k6 load test script is available in `load-test/k6-transactions-test.js` (defaults to `BASE_URL=http://localhost:8080`). It executes three sequential scenarios over `5m08.9s`:
1. `smoke_warmup`: 5 constant VUs for 30s
2. `ramp_up_load`: Ramps 20 → 50 → 100 VUs → 0 over 3m
3. `spike_test`: Burst up to 150 VUs over 1m20s

### Run Load Test
```bash
k6 run load-test/k6-transactions-test.js
```

### Benchmark Results (Reliability Tax: Baseline vs. Transactional Outbox + Flyway + DLT)

Measured locally against the full `docker-compose.yml` stack (`k6 run load-test/k6-transactions-test.js`, 5m05s, up to 150 VUs):

| Metric | Baseline (Dual-Write) | Outbox + Flyway + DLT | Delta | Threshold |
| :--- | :---: | :---: | :---: | :---: |
| **Total Requests (`http_reqs`)** | `268,143` | `246,124` | `-8.2%` | — |
| **Accepted (`202 Accepted`)** | `267,338` | `245,129` | `-8.3%` | `> 0` |
| **Throughput** | `867.94 req/s` | `806.80 req/s` | `-7.0%` | — |
| **Error Rate (`http_req_failed`)** | `0.29%` | `0.40%` | `+0.11 pp` | `< 1.00%` ✓ |
| **p50 Latency (`status:202`)** | `2.10 ms` | `1.41 ms` | `-0.69 ms` | `< 50 ms` ✓ |
| **p95 Latency (`status:202`)** | `10.75 ms` | `27.40 ms` | `+16.65 ms` | `< 150 ms` ✓ |
| **p99 Latency (`status:202`)** | `90.87 ms` | `223.41 ms` | `+132.54 ms` | `< 300 ms` ✓ |
| **All Thresholds Passed** | YES | YES | — | PASS ✓ |

**Trade-off Analysis**: Adding atomic dual-table persistence (`ledger_entries` + `outbox_events`), `FOR UPDATE SKIP LOCKED` relay polling, and `enable-auto-commit=false` (`AckMode.RECORD`) introduced a **~7.0% throughput tax** and higher tail latency during the 150-VU spike on shared single-host Docker resources while keeping p50 at `1.41 ms` and passing every SLA threshold—in exchange for eliminating dual-write event loss and consumer poison-pill blocking.

**Test Environment & Hardware Specs**:
- **CPU**: AMD Ryzen 7 6800HS with Radeon Graphics (8 cores / 16 logical processors)
- **Memory**: 16 GB host RAM (15.25 GiB usable; ~7.4 GiB allocated to Docker Desktop WSL2 VM)
- **OS**: Windows 11 Home Single Language (`amd64`)
- **Runtime**: Docker Desktop 4.82.0 (Docker Engine 29.6.1), `eclipse-temurin:21-jre-alpine` containers, `k6 v2.4.0`

---

## Testing & Code Coverage

### Run Tests Locally
```bash
mvn clean verify
```
*(Run unit tests and JaCoCo coverage checks without Docker Testcontainers integration tests via `mvn clean verify -DskipITs`.)*

### JaCoCo Coverage Enforcement
`jacoco-maven-plugin:0.8.12` enforces `>= 80%` (`0.80`) minimum line and branch coverage per bundle during `verify` (excluding `**/config/**`, `**/dto/**`, `**/events/**`, `**/enums/**`, `**/model/**`, `**/entity/**`, and `**/*Application.*`). Because `common` consists solely of DTOs, events, and enums, 0 classes are analyzed in `common`, while `transaction-service` and `ledger-service` are enforced against the `0.80` thresholds. Build fails automatically if coverage drops below threshold.

View generated HTML reports at:
- `transaction-service/target/site/jacoco/index.html`
- `ledger-service/target/site/jacoco/index.html`
- `common/target/site/jacoco/index.html`

---

## License
MIT License. Built as an enterprise portfolio architecture showcase.
