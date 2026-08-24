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
    
    subgraph "Transaction Service (Port 8081)"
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
    end

    subgraph "Ledger Service (Port 8082)"
        LC["Kafka Consumer<br>transactions.created"]
        VE["Validation Engine<br>• Amount bounds<br>• Velocity check"]
        RL["Sliding Window<br>Rate Limiter"]
        LS["LedgerService"]
        LP["Kafka Producer<br>transactions.processed"]
        PG[("PostgreSQL 16<br>Ledger DB")]
        
        LC --> VE
        VE --> RL
        VE --> LS
        LS --> PG
        LS --> LP
    end

    subgraph "Observability Stack"
        Jaeger["Jaeger / OpenTelemetry Tracing<br>UI: :16686"]
        ELK["ELK Stack<br>Elasticsearch :9200 | Kibana :5601"]
    end

    Client -->|1. Submit Transaction| TC
    TP -->|2. Emit Event| TopicCreated
    TopicCreated -->|3. Consume Event| LC
    LP -->|4. Emit Outcome| TopicProcessed
    TopicProcessed -->|5. Update Local Status| TC_Sub
    Client -->|6. Query Status| TC
    
    TS -.->|W3C Trace Context| Jaeger
    LS -.->|W3C Trace Context| Jaeger
    TS -.->|JSON Logs| ELK
    LS -.->|JSON Logs| ELK
```

### Business Rules & Domain Validation

| Rule | Description | Outcome |
| :--- | :--- | :--- |
| **Negative / Zero Amount** | Transaction `amount <= 0.00` | `REJECTED` (`Amount must be strictly positive`) |
| **Large / Suspicious Amount** | Transaction `amount > 10,000.00` | `REJECTED` (`Amount exceeds maximum transaction threshold of 10,000.00`) |
| **Velocity Check (Rate Limit)** | Same `accountId` submits `> 5` transactions within `60 seconds` | `REJECTED` (`Rate limit exceeded: maximum 5 transactions per 60s`) |
| **Duplicate Transaction** | Transaction with identical `id` already finalized in ledger | `REJECTED` (`Transaction already exists in ledger`) |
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
├── ledger-service/                       # Rejection Rules, Rate Limiter, JPA Persistence
│   ├── Dockerfile
│   └── src/
├── docker/                               # Infrastructure Configuration
│   ├── postgres/init.sql                 # DDL schema initialization
│   └── logstash/logstash.conf            # JSON Logstash ingestion pipeline
├── docker-compose.yml                    # Full stack (Kafka KRaft, Postgres, Jaeger, ELK, Apps)
├── k8s/                                  # Production Kubernetes Declarative Manifests
├── load-test/                            # k6 Performance & Latency Benchmark Scripts
├── docs/                                 # Technical Specifications and Timeline Log
│   └── timeline.md
└── .github/workflows/                    # GitHub Actions CI/CD Pipeline
    └── ci.yml
```

---

## Quick Start (Docker Compose)

### Prerequisites
- Docker Engine 24+ & Docker Compose v2+
- 4GB+ available RAM

### 1. Launch the Stack

```bash
docker compose up -d
```

### 2. Verify Health Status

```bash
# Check service health
curl http://localhost:8081/actuator/health
curl http://localhost:8082/actuator/health
```

### 3. Exposed Ports

| Component | Port | Description |
| :--- | :--- | :--- |
| `transaction-service` | `8081` | REST API (`/transactions`, `/actuator`) |
| `ledger-service` | `8082` | Actuator & Metrics (`/actuator`) |
| `kafka` | `9092` | Kafka Broker (KRaft mode) |
| `postgres` | `5432` | PostgreSQL 16 (`finflow_ledger`) |
| `jaeger` | `16686` | Distributed Tracing UI |
| `kibana` | `5601` | Centralized Log Aggregation UI |
| `elasticsearch` | `9200` | Elasticsearch Engine |

---

## Example Usage & Verification

### 1. Submit a Valid Transaction (`PROCESSED`)

```bash
curl -i -X POST http://localhost:8081/transactions \
  -H "Content-Type: application/json" \
  -d '{
    "id": "c3a2e5d8-7b91-4c12-9e8a-1a2b3c4d5e6f",
    "accountId": "ACC-USER-100",
    "amount": 250.00,
    "currency": "USD",
    "type": "DEBIT",
    "timestamp": "2026-08-24T10:00:00Z"
  }'
```

**Response (`202 Accepted`):**
```json
{
  "id": "c3a2e5d8-7b91-4c12-9e8a-1a2b3c4d5e6f",
  "status": "PENDING",
  "message": "Transaction accepted for asynchronous processing"
}
```

### 2. Check Transaction Status

```bash
curl -s http://localhost:8081/transactions/c3a2e5d8-7b91-4c12-9e8a-1a2b3c4d5e6f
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
  "rejectionReason": null
}
```

### 3. Submit a Suspicious / Large Transaction (`REJECTED`)

```bash
curl -i -X POST http://localhost:8081/transactions \
  -H "Content-Type: application/json" \
  -d '{
    "id": "f8abff63-5dfd-4d3c-8e09-5cc4fc5b8efd",
    "accountId": "ACC-USER-100",
    "amount": 15000.00,
    "currency": "USD",
    "type": "DEBIT",
    "timestamp": "2026-08-24T10:01:00Z"
  }'
```

**Query Status:**
```bash
curl -s http://localhost:8081/transactions/f8abff63-5dfd-4d3c-8e09-5cc4fc5b8efd
```

**Response:**
```json
{
  "id": "f8abff63-5dfd-4d3c-8e09-5cc4fc5b8efd",
  "accountId": "ACC-USER-100",
  "amount": 15000.00,
  "currency": "USD",
  "type": "DEBIT",
  "status": "REJECTED",
  "rejectionReason": "Amount exceeds maximum transaction threshold of 10,000.00."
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
Open [http://localhost:5601](http://localhost:5601) in your browser:
1. Navigate to **Discover** and select index pattern `finflow-logs-*`.
2. Filter logs for a specific transaction ID:
   ```text
   transactionId: "c3a2e5d8-7b91-4c12-9e8a-1a2b3c4d5e6f"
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

A parameterized k6 load test script is available in `load-test/k6-transactions-test.js`.

### Run Load Test
```bash
k6 run load-test/k6-transactions-test.js
```

### Benchmark Results
<!-- TODO: record real p50/p95/p99 latency and throughput from load-test/results after executing against target hardware -->
- **Target Concurrency**: Ramped up to 50 VUs
- **Throughput**: `<!-- TODO: record real requests/sec -->`
- **p50 Latency**: `<!-- TODO: record real p50 ms -->`
- **p95 Latency**: `<!-- TODO: record real p95 ms -->`
- **p99 Latency**: `<!-- TODO: record real p99 ms -->`

---

## Testing & Code Coverage

### Run Tests Locally
```bash
mvn clean verify
```

### JaCoCo Coverage Enforcement
JaCoCo rule enforcement is configured at `>= 80%` line and branch coverage across all services. Build fails automatically if coverage drops below threshold.

View generated HTML reports at:
- `transaction-service/target/site/jacoco/index.html`
- `ledger-service/target/site/jacoco/index.html`
- `common/target/site/jacoco/index.html`

---

## License
MIT License. Built as an enterprise portfolio architecture showcase.
