# FinFlow Test Infrastructure & Comprehensive 4-Tier Test Matrix

**Document Version**: 1.0.0  
**Target Platform**: Java 21, Spring Boot 3.3.x, Apache Kafka (KRaft), PostgreSQL 16, Testcontainers, JaCoCo, k6  
**Integrity & Mode**: Opaque-box, Requirement-Driven, Progressive Testability

---

## 1. Test Philosophy & Core Principles

### 1.1 Opaque-Box & Contract-Driven Verification
FinFlow employs an **opaque-box testing philosophy**: tests interact with the system strictly through its external, observable boundaries without inspecting or relying on private internal implementation details.
- **REST Endpoints**: HTTP requests (`POST /transactions`, `GET /transactions/{id}`, `/actuator/health`) evaluated against standard HTTP status codes (`202`, `200`, `400`, `404`, `409`), response headers, and JSON schema payloads.
- **Kafka Event Streaming**: Verification of published and consumed event records on `transactions.created` and `transactions.processed`, validating event payloads, keys (`accountId` or `id`), and correlation/tracing headers (`traceparent`, `X-Correlation-ID`).
- **Persistence State**: Direct query verification against PostgreSQL `ledger_entries` tables to validate relational schema integrity, transaction timestamps, exact decimal amounts, and rejection reasons.
- **Distributed Tracing & Logging**: Verification of W3C `traceparent` propagation across HTTP and Kafka, and structured JSON logs containing `traceId`, `spanId`, and `correlationId`.

### 1.2 Authoritative Expected Output Derivation
All test assertions, expectations, and boundary conditions are derived strictly from:
1. `ORIGINAL_REQUEST.md` (Functional requirements R1–R6 and Acceptance Criteria).
2. `PROJECT.md` (Interface contracts, domain models, validation rules, SLA thresholds).

No test is written to fit a specific ad-hoc implementation; every expected value is anchored to the system specification.

### 1.3 Progressive Testability & Independence
- **Progressive Testability**: Tests are stratified by milestone. Tests for Milestone $M_n$ depend only on features implemented in $M_n$ and completed preceding milestones ($M_1 \dots M_{n-1}$).
- **Test Isolation**: Every test is self-contained. Integration tests execute against isolated database schemas, dynamic Kafka topics/consumer groups, or singleton Testcontainers with clean state resets.
- **Deterministic & Flake-Free Execution**: Asynchronous event transitions are asserted using polling mechanisms with bounded timeouts (`Awaitility` with exponential backoff and maximum 10s wait) rather than arbitrary `Thread.sleep()`.

### 1.4 Adversarial & Stress Verification
The test suite includes dedicated adversarial vectors:
- Non-standard inputs: UTF-8 special characters, maximum precision decimals, SQL/script injection payloads in strings.
- Boundary condition violations: Negative amounts (`-0.01`), zero amount (`0.00`), boundary amounts (`10000.00` vs `10000.01`).
- Rate limiting stress: Rapid concurrent request bursts to test 60-second sliding window counters and race conditions.
- Failure mode resilience: Corrupted Kafka payloads, duplicate transaction submissions, unparseable UUIDs, missing headers.

---

## 2. Test Harness Architecture

```
+---------------------------------------------------------------------------------------------------+
|                                      TEST RUNNER / HARNESS                                        |
|                                                                                                   |
|  +---------------------------+   +---------------------------+   +-----------------------------+  |
|  |     Unit Tests (M4)       |   |  Integration Tests (M4)   |   |     Load Tests (M4/M5)      |  |
|  |   JUnit 5 + Mockito       |   | Testcontainers + Awaitily |   |        k6 Scenario          |  |
|  | - Bean Validation         |   | - Kafka KRaft Container   |   | - 100 Virtual Users         |  |
|  | - Rejection Rule Engine   |   | - PostgreSQL Container    |   | - p50/p95/p99 Latency SLAs  |  |
|  | - Service & Controller    |   | - Real HTTP/Kafka/DB flow |   | - Error rate < 1%           |  |
|  +-------------+-------------+   +-------------+-------------+   +--------------+--------------+  |
+----------------|-------------------------------|--------------------------------|-----------------+
                 |                               |                                |
                 v                               v                                v
+--------------------------------+ +-----------------------------+ +--------------------------------+
|      JaCoCo Coverage Gate      | |   Distributed Observability | |     CI/CD Execution Pipeline   |
|  - Minimum Line Coverage: 80%  | |   - OTel Traceparent Header | |  - GitHub Actions Workflow     |
|  - Minimum Branch Coverage: 80%| |   - Logback JSON & MDC audit| |  - Multi-stage Docker Builds   |
|  - Enforced on `mvn verify`    | |   - Jaeger / ELK assertions | |  - Kubernetes Manifest Lint    |
+--------------------------------+ +-----------------------------+ +--------------------------------+
```

### 2.1 Technology Stack & Test Libraries
| Component | Technology | Version | Purpose |
|---|---|---|---|
| **Test Framework** | JUnit Jupiter (JUnit 5) | `5.10.2` | Core test runner, assertions, lifecycle |
| **Mocking Engine** | Mockito | `5.11.0` | Unit test isolation for controller & service layers |
| **REST Testing** | MockMvc / Spring WebTestClient | Spring Boot 3.3.x | Opaque HTTP endpoint verification |
| **Integration Containers** | Testcontainers (Kafka & PostgreSQL) | `1.19.8` | Real containerized Kafka KRaft and Postgres 16 |
| **Async Verification** | Awaitility | `4.2.1` | Eventual consistency assertions on Kafka & DB |
| **Code Coverage** | JaCoCo Maven Plugin | `0.8.12` | Static & dynamic bytecode coverage enforcement (>=80%) |
| **Load Testing** | Grafana k6 | `>= 0.50.0` | Concurrency, throughput, and latency percentile testing |
| **JSON Schema & Assertions** | JSONAssert / AssertJ | `3.25.3` | Fluent, expressive contract assertions |

### 2.2 Testcontainers Lifecycle Configuration
Integration tests extend a reusable, singleton container base pattern to minimize container bootstrap overhead while guaranteeing test isolation.

```java
// AbstractIntegrationTest Base Architecture Blueprint
@SpringBootTest(webEnvironment = SpringBootTest.WebEnvironment.RANDOM_PORT)
@Testcontainers
public abstract class AbstractIntegrationTest {

    @Container
    static final KafkaContainer KAFKA = new KafkaContainer(
        DockerImageName.parse("confluentinc/cp-kafka:7.6.0")
    ).withKraft();

    @Container
    static final PostgreSQLContainer<?> POSTGRES = new PostgreSQLContainer<>(
        DockerImageName.parse("postgres:16-alpine")
    ).withDatabaseName("finflow_test_db")
     .withUsername("finflow_test")
     .withPassword("finflow_test");

    @DynamicPropertySource
    static void configureProperties(DynamicPropertyRegistry registry) {
        registry.add("spring.kafka.bootstrap-servers", KAFKA::getBootstrapServers);
        registry.add("spring.datasource.url", POSTGRES::getJdbcUrl);
        registry.add("spring.datasource.username", POSTGRES::getUsername);
        registry.add("spring.datasource.password", POSTGRES::getPassword);
    }
}
```

---

## 3. Comprehensive 4-Tier Test Matrix

### 3.1 Tier 1: Smoke & Sanity Tests (>=5 per Feature)
Smoke tests ensure basic functionality, valid payload ingestion, serialization, and container sanity.

| Feature ID | Test ID | Description | Input / Trigger | Expected Output / Assertion | Source |
|---|---|---|---|---|---|
| **F1: Common Module** | T1-F01-01 | DTO Serialization | Valid `TransactionRequest` | JSON string matches schema | ORIGINAL_REQUEST R1 |
| **F1: Common Module** | T1-F01-02 | DTO Deserialization | Valid JSON payload | `TransactionRequest` object populated | ORIGINAL_REQUEST R1 |
| **F1: Common Module** | T1-F01-03 | Event Record Integrity | `TransactionCreatedEvent` instantiation | All fields accessible, immutable | ORIGINAL_REQUEST R1 |
| **F1: Common Module** | T1-F01-04 | Enum `TransactionType` | Parse `DEBIT` / `CREDIT` | Enum instances resolved correctly | ORIGINAL_REQUEST R1 |
| **F1: Common Module** | T1-F01-05 | Enum `TransactionStatus` | Values `PENDING`, `PROCESSED`, `REJECTED` | Enum equality validated | ORIGINAL_REQUEST R1 |
| **F2: Git & Repo** | T1-F02-01 | Git Repo Initialized | Check `.git` directory | Directory exists, valid HEAD | ORIGINAL_REQUEST R6 |
| **F2: Git & Repo** | T1-F02-02 | `.gitignore` Configured | Check `.gitignore` contents | `target/`, `.idea/`, `*.log` present | ORIGINAL_REQUEST R6 |
| **F2: Git & Repo** | T1-F02-03 | Commit Format Check | `git log -1` | Conventional prefix (`feat:`, `test:`, etc.) | ORIGINAL_REQUEST R6 |
| **F2: Git & Repo** | T1-F02-04 | Clean Working Tree | `git status --porcelain` | Empty output on clean state | ORIGINAL_REQUEST R6 |
| **F2: Git & Repo** | T1-F02-05 | Branch Check | `git branch --show-current` | `main` or default branch | ORIGINAL_REQUEST R6 |
| **F3: Ingestion API** | T1-F03-01 | Valid DEBIT Ingestion | `POST /transactions` (DEBIT, $150.00, USD) | HTTP `202 Accepted`, `status=PENDING` | PROJECT.md Contract 1 |
| **F3: Ingestion API** | T1-F03-02 | Valid CREDIT Ingestion | `POST /transactions` (CREDIT, $500.00, EUR) | HTTP `202 Accepted`, `status=PENDING` | PROJECT.md Contract 1 |
| **F3: Ingestion API** | T1-F03-03 | Custom Correlation Header | `POST /transactions` with `X-Correlation-ID` | HTTP `202`, header returned or propagated | PROJECT.md Contract 1 |
| **F3: Ingestion API** | T1-F03-04 | Generated Correlation ID | `POST /transactions` without header | System generates UUID correlation ID | PROJECT.md Contract 1 |
| **F3: Ingestion API** | T1-F03-05 | Ingestion Response Schema | `POST /transactions` valid payload | Response body contains `id`, `status` | PROJECT.md Contract 1 |
| **F4: Query API** | T1-F04-01 | Query Existing Pending Tx | `GET /transactions/{id}` immediately | HTTP `200 OK`, `status=PENDING` | PROJECT.md Contract 2 |
| **F4: Query API** | T1-F04-02 | Query Non-Existing Tx | `GET /transactions/{random-uuid}` | HTTP `404 Not Found` | PROJECT.md Contract 2 |
| **F4: Query API** | T1-F04-03 | Query Processed Tx | `GET /transactions/{id}` after event | HTTP `200 OK`, `status=PROCESSED` | PROJECT.md Contract 2 |
| **F4: Query API** | T1-F04-04 | Query Rejected Tx | `GET /transactions/{id}` after reject | HTTP `200 OK`, `status=REJECTED` | PROJECT.md Contract 2 |
| **F4: Query API** | T1-F04-05 | Query Invalid UUID Format | `GET /transactions/not-a-uuid` | HTTP `400 Bad Request` | PROJECT.md Contract 2 |
| **F5: Kafka Producer** | T1-F05-01 | Topic Emission Sanity | Publish `TransactionCreatedEvent` | Message received on `transactions.created` | ORIGINAL_REQUEST R1 |
| **F5: Kafka Producer** | T1-F05-02 | Partition Key Assertion | Publish with `accountId="ACC-1"` | Kafka Record key equals `"ACC-1"` | PROJECT.md Contract 3 |
| **F5: Kafka Producer** | T1-F05-03 | Header Propagation | Publish with correlation ID | Kafka Record header contains correlation ID | PROJECT.md Contract 3 |
| **F5: Kafka Producer** | T1-F05-04 | JSON Serializer Sanity | Publish Event | Serialized JSON valid in Kafka | ORIGINAL_REQUEST R1 |
| **F5: Kafka Producer** | T1-F05-05 | Non-blocking Send | Trigger REST Ingestion | HTTP returns before Kafka ack completes | ORIGINAL_REQUEST R1 |
| **F6: Kafka Consumer** | T1-F06-01 | Ingestion Consumer Sanity | Emit event on `transactions.created` | `ledger-service` listener triggered | ORIGINAL_REQUEST R1 |
| **F6: Kafka Consumer** | T1-F06-02 | Ingestion Deserialization | Send JSON `TransactionCreatedEvent` | Consumer parses strongly-typed DTO | ORIGINAL_REQUEST R1 |
| **F6: Kafka Consumer** | T1-F06-03 | Consumer Group Binding | Send message to consumer group | Assigned partition processes record | ORIGINAL_REQUEST R1 |
| **F6: Kafka Consumer** | T1-F06-04 | Offset Auto-Commit Check | Process message successfully | Offset committed to broker | ORIGINAL_REQUEST R1 |
| **F6: Kafka Consumer** | T1-F06-05 | Header Extraction Check | Send with `traceparent` header | Consumer context receives traceparent | ORIGINAL_REQUEST R3 |
| **F7: Ledger Engine** | T1-F07-01 | Rule: Zero Amount | `amount = 0.00` | Rejection: `INVALID_AMOUNT_NON_POSITIVE` | ORIGINAL_REQUEST R1 |
| **F7: Ledger Engine** | T1-F07-02 | Rule: Negative Amount | `amount = -50.00` | Rejection: `INVALID_AMOUNT_NON_POSITIVE` | ORIGINAL_REQUEST R1 |
| **F7: Ledger Engine** | T1-F07-03 | Rule: Exceeds 10,000 | `amount = 15000.00` | Rejection: `EXCEEDS_MAX_LIMIT_10000` | ORIGINAL_REQUEST R1 |
| **F7: Ledger Engine** | T1-F07-04 | Rule: Valid Amount In-Range | `amount = 250.00` | Status: `PROCESSED`, Reason: `APPROVED` | ORIGINAL_REQUEST R1 |
| **F7: Ledger Engine** | T1-F07-05 | Rule: Velocity Basic Sanity | Single txn within 60s | Status: `PROCESSED` | ORIGINAL_REQUEST R1 |
| **F8: Postgres JPA** | T1-F08-01 | Entity Persistence Sanity | Save `LedgerEntry` | Record exists in `ledger_entries` table | ORIGINAL_REQUEST R1 |
| **F8: Postgres JPA** | T1-F08-02 | Primary Key / ID Column | Save entry with UUID | `id` column matches UUID | ORIGINAL_REQUEST R1 |
| **F8: Postgres JPA** | T1-F08-03 | Amount Precision Check | Save `amount = 1234.56` | DB column stores `1234.56` | ORIGINAL_REQUEST R1 |
| **F8: Postgres JPA** | T1-F08-04 | Status Column Storage | Save status `PROCESSED` | `status` column equals `'PROCESSED'` | ORIGINAL_REQUEST R1 |
| **F8: Postgres JPA** | T1-F08-05 | Timestamp Recording | Save entry | `created_at` timestamp non-null | ORIGINAL_REQUEST R1 |
| **F9: Outcome Producer** | T1-F09-01 | Processed Event Emit | Process valid transaction | `TransactionProcessedEvent` on topic | ORIGINAL_REQUEST R1 |
| **F9: Outcome Producer** | T1-F09-02 | Rejected Event Emit | Process invalid transaction | `TransactionProcessedEvent` (REJECTED) | ORIGINAL_REQUEST R1 |
| **F9: Outcome Producer** | T1-F09-03 | Outcome Key Integrity | Emit outcome event | Record key matches `accountId` or `id` | PROJECT.md Contract 4 |
| **F9: Outcome Producer** | T1-F09-04 | Reason in Event | Emit rejected event | `rejectionReason` field populated | PROJECT.md Contract 4 |
| **F9: Outcome Producer** | T1-F09-05 | Headers on Outcome | Emit event | `X-Correlation-ID` header attached | PROJECT.md Contract 4 |
| **F10: Status Sync** | T1-F10-01 | Sync Processed Status | Consume `PROCESSED` event | Local store updated to `PROCESSED` | ORIGINAL_REQUEST R1 |
| **F10: Status Sync** | T1-F10-02 | Sync Rejected Status | Consume `REJECTED` event | Local store updated to `REJECTED` | ORIGINAL_REQUEST R1 |
| **F10: Status Sync** | T1-F10-03 | Sync Unknown ID Handling | Consume event for missing ID | Logged as warning, no crash | ORIGINAL_REQUEST R1 |
| **F10: Status Sync** | T1-F10-04 | Sync Latency Assertion | Emit outcome event | Store updated within 500ms | ORIGINAL_REQUEST R1 |
| **F10: Status Sync** | T1-F10-05 | Sync Query Reflection | Consume outcome -> GET /tx | HTTP GET returns updated status | ORIGINAL_REQUEST R1 |
| **F11: Distributed Trace** | T1-F11-01 | HTTP Span Creation | Send HTTP request | Active span generated in tracer | ORIGINAL_REQUEST R3 |
| **F11: Distributed Trace** | T1-F11-02 | Traceparent Propagation | Send HTTP with traceparent | Kafka producer injects traceparent | ORIGINAL_REQUEST R3 |
| **F11: Distributed Trace** | T1-F11-03 | Kafka Consumer Span | Ledger consumes message | Span parent matches Kafka header | ORIGINAL_REQUEST R3 |
| **F11: Distributed Trace** | T1-F11-04 | Trace ID Continuity | Trace full request | HTTP and Kafka spans share `traceId` | ORIGINAL_REQUEST R3 |
| **F11: Distributed Trace** | T1-F11-05 | Actuator Tracing Health | Query `/actuator/health` | Tracing exporter status healthy | ORIGINAL_REQUEST R3 |
| **F12: JSON Logging** | T1-F12-01 | Logback JSON Format | Log message at INFO | Output is single-line valid JSON | ORIGINAL_REQUEST R3 |
| **F12: JSON Logging** | T1-F12-02 | Log Field: `traceId` | Log inside active trace | JSON contains `"traceId": "..."` | ORIGINAL_REQUEST R3 |
| **F12: JSON Logging** | T1-F12-03 | Log Field: `spanId` | Log inside active trace | JSON contains `"spanId": "..."` | ORIGINAL_REQUEST R3 |
| **F12: JSON Logging** | T1-F12-04 | Log Field: `correlationId` | Log with MDC correlation ID | JSON contains `"correlationId": "..."` | ORIGINAL_REQUEST R3 |
| **F12: JSON Logging** | T1-F12-05 | Log Level & Timestamp | Log ERROR exception | JSON contains `@timestamp` & `level` | ORIGINAL_REQUEST R3 |
| **F13: Dockerfiles** | T1-F13-01 | Transaction Dockerfile | Build multi-stage image | Exit code 0, image built | ORIGINAL_REQUEST R2 |
| **F13: Dockerfiles** | T1-F13-02 | Ledger Dockerfile | Build multi-stage image | Exit code 0, image built | ORIGINAL_REQUEST R2 |
| **F13: Dockerfiles** | T1-F13-03 | Layer Optimization | Inspect image history | Builder layers discarded | ORIGINAL_REQUEST R2 |
| **F13: Dockerfiles** | T1-F13-04 | Non-Root User Execution | Inspect Dockerfile USER | Runs as non-root user (e.g. `appuser`) | ORIGINAL_REQUEST R2 |
| **F13: Dockerfiles** | T1-F13-05 | Container Port Exposure | Inspect EXPOSE instruction | Ports 8080 / 8081 exposed | ORIGINAL_REQUEST R2 |
| **F14: Docker Compose** | T1-F14-01 | Compose File Syntax | `docker-compose config` | YAML validation passes | ORIGINAL_REQUEST R2 |
| **F14: Docker Compose** | T1-F14-02 | KRaft Kafka Service | Check Kafka service config | KRaft mode configured (no Zookeeper) | ORIGINAL_REQUEST R2 |
| **F14: Docker Compose** | T1-F14-03 | Postgres Service Config | Check Postgres service | Port 5432, healthcheck defined | ORIGINAL_REQUEST R2 |
| **F14: Docker Compose** | T1-F14-04 | Jaeger Tracing Service | Check Jaeger service | Ports 16686 / 4317 configured | ORIGINAL_REQUEST R2 |
| **F14: Docker Compose** | T1-F14-05 | ELK Stack Services | Check Elasticsearch/Logstash/Kibana | Port 5000/9200/5601 configured | ORIGINAL_REQUEST R2 |
| **F15: K8s Manifests** | T1-F15-01 | Namespace Manifest | Validate `00-namespace.yaml` | Valid k8s Namespace definition | ORIGINAL_REQUEST R2 |
| **F15: K8s Manifests** | T1-F15-02 | ConfigMap & Secret | Validate `01-configmap`, `02-secret` | Environment variables defined | ORIGINAL_REQUEST R2 |
| **F15: K8s Manifests** | T1-F15-03 | Service Deployments | Validate `20-` & `21-` manifests | Deployments with replicas & containers | ORIGINAL_REQUEST R2 |
| **F15: K8s Manifests** | T1-F15-04 | Health Probes Check | Check Deployment pods | `livenessProbe` & `readinessProbe` set | ORIGINAL_REQUEST R2 |
| **F15: K8s Manifests** | T1-F15-05 | Resource Requests/Limits | Check container resources | `cpu` and `memory` limits defined | ORIGINAL_REQUEST R2 |
| **F16: Unit Tests** | T1-F16-01 | JUnit 5 Execution | `mvn test` execution | All unit tests execute | ORIGINAL_REQUEST R4 |
| **F16: Unit Tests** | T1-F16-02 | Mockito Isolation | Run mocked service test | No external network/DB calls | ORIGINAL_REQUEST R4 |
| **F16: Unit Tests** | T1-F16-03 | Controller WebMvcTest | Test REST controllers | Fast execution (< 500ms) | ORIGINAL_REQUEST R4 |
| **F16: Unit Tests** | T1-F16-04 | Exception Handler Test | Trigger ConstraintViolation | Returns formatted `ErrorResponse` | ORIGINAL_REQUEST R4 |
| **F16: Unit Tests** | T1-F16-05 | Rule Engine Unit Tests | Test all validation rules | 100% logic covered | ORIGINAL_REQUEST R4 |
| **F17: Testcontainers** | T1-F17-01 | Kafka Container Boot | Start KafkaContainer | Broker accessible via bootstrap url | ORIGINAL_REQUEST R4 |
| **F17: Testcontainers** | T1-F17-02 | Postgres Container Boot | Start PostgreSQLContainer | JDBC connection succeeds | ORIGINAL_REQUEST R4 |
| **F17: Testcontainers** | T1-F17-03 | Dynamic Property Binding | Verify `@DynamicPropertySource` | Spring context injected with ports | ORIGINAL_REQUEST R4 |
| **F17: Testcontainers** | T1-F17-04 | Auto-Cleanup on Stop | JVM shutdown | Containers destroyed cleanly | ORIGINAL_REQUEST R4 |
| **F17: Testcontainers** | T1-F17-05 | Reusable Base Pattern | Run multiple test classes | Container reuse / fast turnaround | ORIGINAL_REQUEST R4 |
| **F18: JaCoCo Coverage** | T1-F18-01 | Plugin Execution | Run `mvn test jacoco:report` | `target/site/jacoco/index.html` exists | ORIGINAL_REQUEST R4 |
| **F18: JaCoCo Coverage** | T1-F18-02 | Line Metric Generation | Inspect jacoco.xml | Line coverage counters present | ORIGINAL_REQUEST R4 |
| **F18: JaCoCo Coverage** | T1-F18-03 | Branch Metric Generation | Inspect jacoco.xml | Branch coverage counters present | ORIGINAL_REQUEST R4 |
| **F18: JaCoCo Coverage** | T1-F18-04 | Class Exclusions | Inspect Jacoco config | DTO/Entity/Config excluded | ORIGINAL_REQUEST R4 |
| **F18: JaCoCo Coverage** | T1-F18-05 | Coverage Threshold Check | Run `mvn jacoco:check` | Fails if < 80%, passes if >= 80% | ORIGINAL_REQUEST R4 |
| **F19: k6 Load Test** | T1-F19-01 | Syntax Validation | `k6 run --vus 1 --iterations 1` | Script parses without syntax errors | ORIGINAL_REQUEST R5 |
| **F19: k6 Load Test** | T1-F19-02 | Dynamic Payload Sanity | Run 1 iteration | Generates random UUID & accountId | ORIGINAL_REQUEST R5 |
| **F19: k6 Load Test** | T1-F19-03 | Configurable BASE_URL | Pass `-e BASE_URL=...` | Requests targeted to specified URL | ORIGINAL_REQUEST R5 |
| **F19: k6 Load Test** | T1-F19-04 | HTTP 202 Assertion | Target running mock/service | Check status 202 passes | ORIGINAL_REQUEST R5 |
| **F19: k6 Load Test** | T1-F19-05 | Latency Metric Export | Inspect k6 summary | `http_req_duration` p50/p95/p99 present | ORIGINAL_REQUEST R5 |
| **F20: GitHub Actions** | T1-F20-01 | YAML Validation | Parse `.github/workflows/ci.yml` | Valid GitHub Actions syntax | ORIGINAL_REQUEST R5 |
| **F20: GitHub Actions** | T1-F20-02 | Trigger Configuration | Check triggers | `push` and `pull_request` on `main` | ORIGINAL_REQUEST R5 |
| **F20: GitHub Actions** | T1-F20-03 | JDK 21 Setup Step | Check actions | Uses `actions/setup-java@v4` (Java 21) | ORIGINAL_REQUEST R5 |
| **F20: GitHub Actions** | T1-F20-04 | Maven Verify Step | Check run step | `mvn clean verify` executed | ORIGINAL_REQUEST R5 |
| **F20: GitHub Actions** | T1-F20-05 | JaCoCo Artifact Upload | Check upload action | Uploads coverage reports on finish | ORIGINAL_REQUEST R5 |
| **F21: Documentation** | T1-F21-01 | README Exists | Check `README.md` | Non-empty file in root | ORIGINAL_REQUEST R6 |
| **F21: Documentation** | T1-F21-02 | Architecture Diagram | Inspect `README.md` | ASCII or Mermaid diagram present | ORIGINAL_REQUEST R6 |
| **F21: Documentation** | T1-F21-03 | Quickstart Instructions | Inspect `README.md` | `docker-compose up` steps documented | ORIGINAL_REQUEST R6 |
| **F21: Documentation** | T1-F21-04 | Curl Verification Guide | Inspect `README.md` | `curl` commands for POST & GET | ORIGINAL_REQUEST R6 |
| **F21: Documentation** | T1-F21-05 | Kibana / RCA Section | Inspect `README.md` | Log search & tracing query guide | ORIGINAL_REQUEST R6 |

---

### 3.2 Tier 2: Comprehensive Functional & Boundary Tests (>=5 per Feature)
Tier 2 focuses on adversarial edge cases, validation rules, error handling (400, 404, 409, 500), concurrency limits, and database constraints.

| Feature ID | Test ID | Description | Test Vector / Input | Expected Result / Assertion |
|---|---|---|---|---|
| **F3: Ingestion API** | T2-F03-01 | Null ID Validation | `POST /transactions` with `"id": null` | HTTP `400 Bad Request`, `errors` list contains `"id"` |
| **F3: Ingestion API** | T2-F03-02 | Blank Account ID | `POST /transactions` with `"accountId": "   "` | HTTP `400 Bad Request`, field error `"accountId"` |
| **F3: Ingestion API** | T2-F03-03 | Invalid ISO-4217 Currency | `POST /transactions` with `"currency": "INVALID"` | HTTP `400 Bad Request`, field error `"currency"` |
| **F3: Ingestion API** | T2-F03-04 | Invalid Type Enum Value | `POST /transactions` with `"type": "TRANSFER"` | HTTP `400 Bad Request`, JSON parse exception handled |
| **F3: Ingestion API** | T2-F03-05 | High-Precision Decimal Amount | `POST /transactions` with `"amount": 100.12345` | Handled correctly / formatted to 2 decimals |
| **F3: Ingestion API** | T2-F03-06 | Duplicate Transaction ID | `POST /transactions` with duplicate UUID | HTTP `409 Conflict` or idempotent `202` |
| **F4: Query API** | T2-F04-01 | Case-Insensitive UUID | `GET /transactions/{UPPERCASE-UUID}` | Resolves correctly, returns transaction state |
| **F4: Query API** | T2-F04-02 | SQL Injection in Path | `GET /transactions/'%20OR%201=1--` | HTTP `400 Bad Request` (Invalid UUID format) |
| **F4: Query API** | T2-F04-03 | Special Characters in ID | `GET /transactions/<script>alert(1)</script>` | HTTP `400 Bad Request` |
| **F4: Query API** | T2-F04-04 | High Concurrency Read | 50 concurrent `GET` requests for same ID | All return HTTP `200 OK` with identical status |
| **F4: Query API** | T2-F04-05 | Query Transition State | Query `GET` while state transitions | Status reflects exact monotonic state transition |
| **F7: Ledger Engine** | T2-F07-01 | Exact Boundary: $0.01 | `amount = 0.01` (minimum valid) | Status: `PROCESSED`, Reason: `APPROVED` |
| **F7: Ledger Engine** | T2-F07-02 | Exact Boundary: $10,000.00 | `amount = 10000.00` (maximum valid) | Status: `PROCESSED`, Reason: `APPROVED` |
| **F7: Ledger Engine** | T2-F07-03 | Exact Boundary: $10,000.01 | `amount = 10000.01` (exceeds max) | Status: `REJECTED`, Reason: `EXCEEDS_MAX_LIMIT_10000` |
| **F7: Ledger Engine** | T2-F07-04 | Rate Limit: 5th Txn in 60s | 5th txn for `ACC-100` within 60s | Status: `PROCESSED` (exactly at limit) |
| **F7: Ledger Engine** | T2-F07-05 | Rate Limit: 6th Txn in 60s | 6th txn for `ACC-100` within 60s | Status: `REJECTED`, Reason: `VELOCITY_LIMIT_EXCEEDED` |
| **F7: Ledger Engine** | T2-F07-06 | Rate Limit Account Isolation | 5 txns on `ACC-A`, 1st txn on `ACC-B` | `ACC-B` txn is `PROCESSED` (independent counters) |
| **F7: Ledger Engine** | T2-F07-07 | Rate Limit Sliding Expiry | 5 txns on `ACC-A`, wait 61s, 6th txn | 6th txn is `PROCESSED` (window reset) |
| **F8: Postgres JPA** | T2-F08-01 | Max Precision Amount | Insert `amount = 9999999999999.99` | Stored without numeric truncation in `DECIMAL(15,2)` |
| **F8: Postgres JPA** | T2-F08-02 | Rejection Reason Persistence | Insert rejected entry with reason | `rejection_reason` matches enum name |
| **F8: Postgres JPA** | T2-F08-03 | Unique Constraint on ID | Insert duplicate `id` into `ledger_entries` | Primary key constraint violation thrown |
| **F8: Postgres JPA** | T2-F08-04 | Null Safety Constraints | Insert entity with null `accountId` | Database `NOT NULL` constraint triggered |
| **F8: Postgres JPA** | T2-F08-05 | Index Lookup Performance | Query by `account_id` and timestamp | Utilizes index, query completes < 10ms |
| **F11: Distributed Trace** | T2-F11-01 | Trace Context Across Kafka | HTTP Request -> Kafka Producer -> Consumer | Single unbroken traceId across all spans |
| **F11: Distributed Trace** | T2-F11-02 | W3C Baggage Propagation | Custom baggage in HTTP header | Baggage extracted in `ledger-service` |
| **F11: Distributed Trace** | T2-F11-03 | Error Tagging on Span | Rejected transaction event | Span marked with error tag and rejection reason |
| **F11: Distributed Trace** | T2-F11-04 | Sampling Rate Assertion | 100 requests submitted | 100% trace sampling recorded (development mode) |
| **F11: Distributed Trace** | T2-F11-05 | DB Query Span Correlation | Ledger JPA repository call | Child span created for Postgres SQL query |
| **F12: JSON Logging** | T2-F12-01 | Exception Stack Trace JSON | Throw runtime exception | Stack trace serialized into `"stack_trace"` field |
| **F2-F12-02** | T2-F12-02 | Correlation ID in MDC | Multi-threaded async processing | MDC `correlationId` preserved across thread handoffs |
| **F12: JSON Logging** | T2-F12-03 | Masking Sensitive Fields | Payload containing sensitive data | Logback sanitizes or omits raw secrets |
| **F12: JSON Logging** | T2-F12-04 | High Throughput Logging | 1,000 log lines per second | Asynchronous appender causes zero HTTP latency drops |
| **F12: JSON Logging** | T2-F12-05 | Logstash TCP Resiliency | Logstash connection down | Appender drops or buffers without crashing service |
| **F18: JaCoCo Coverage** | T2-F18-01 | Line Coverage Enforcement | Codebase with 81% line coverage | `mvn verify` passes |
| **F18: JaCoCo Coverage** | T2-F18-02 | Line Coverage Violation | Artificial drop to 79% line coverage | `mvn verify` fails with build error |
| **F18: JaCoCo Coverage** | T2-F18-03 | Branch Coverage Violation | Missed condition branch (< 80%) | `mvn verify` fails on branch limit |
| **F18: JaCoCo Coverage** | T2-F18-04 | Multi-Module Aggregation | Aggregate report across common/tx/ledger | Combined coverage report accurately generated |
| **F18: JaCoCo Coverage** | T2-F18-05 | Zero Test Artifact Pollution | Check classpaths | Test code excluded from production coverage metrics |

---

### 3.3 Tier 3: Pairwise & Integration Tests (Cross-Module Interactions)
Pairwise tests verify the interaction contracts between cooperating modules, message brokers, and persistent datastores.

```
[HTTP Ingestion] ---> [Kafka: transactions.created] ---> [Ledger Business Engine] ---> [PostgreSQL DB]
       ^                                                                |
       |                                                                v
[HTTP Query / Status] <--- [Local Store Sync] <--- [Kafka: transactions.processed]
```

| Pair ID | Interaction Scope | Test Case | Observable Verification Mechanism |
|---|---|---|---|
| **P-01** | `transaction-service` -> `transactions.created` | Emits event on HTTP 202 | Ingest via REST -> Read Kafka record via Testcontainers Consumer -> Assert payload matches request ID and accountId. |
| **P-02** | `transactions.created` -> `ledger-service` | Ingests event from Kafka | Publish `TransactionCreatedEvent` -> `ledger-service` processes without error -> Await consumer commit. |
| **P-03** | `ledger-service` -> PostgreSQL | Persists ledger entry | Publish valid event -> Awaitility asserts row inserted in `ledger_entries` with status `PROCESSED`. |
| **P-04** | `ledger-service` -> `transactions.processed` | Emits processed outcome | Publish valid event -> Consumer on `transactions.processed` receives record with `status=PROCESSED`. |
| **P-05** | `ledger-service` -> `transactions.processed` (Rejection) | Emits rejection outcome | Publish $15,000 event -> Consumer on `transactions.processed` receives record with `status=REJECTED`, reason `EXCEEDS_MAX_LIMIT_10000`. |
| **P-06** | `transactions.processed` -> `transaction-service` | Updates local status store | Publish `TransactionProcessedEvent` -> Query local store in `transaction-service` -> Status reflects `PROCESSED`. |
| **P-07** | End-to-End REST Flow | Full ingestion to status resolution | `POST /transactions` (202) -> Poll `GET /transactions/{id}` with Awaitility -> Returns `200 OK` with `status=PROCESSED` within 2.0s. |
| **P-08** | End-to-End Rejection Flow | Full rejection to status resolution | `POST /transactions` ($0.00) -> Poll `GET /transactions/{id}` -> Returns `200 OK` with `status=REJECTED`. |
| **P-09** | Tracing Header Context Bridge | HTTP header to Kafka record header | `POST /transactions` with `X-Correlation-ID: custom-123` -> Verify Kafka records on both topics contain `X-Correlation-ID: custom-123`. |
| **P-10** | Sliding Window Rate Limit across Services | 6 rapid HTTP requests | Send 6 requests for `ACC-VEL-1` via REST -> 5 return 202 and transition to `PROCESSED`, 6th transitions to `REJECTED`. |
| **P-11** | Postgres DB Reconnect Resilience | DB temporary disruption | Pause Postgres container -> Resume -> Verify `ledger-service` reconnects and resumes processing queued Kafka events. |
| **P-12** | Kafka Broker Reconnect Resilience | Broker temporary partition | Pause Kafka container -> Resume -> Verify producers and consumers re-establish connection without message loss. |

---

### 3.4 Tier 4: Real-World Application & System Scenarios
Tier 4 exercises complete production lifecycles, high-load concurrency, audit reconciliation, and disaster recovery.

#### Scenario 1: High-Throughput Concurrent Processing Pipeline
- **Vector**: 500 concurrent transactions spanning 50 accounts with mixed DEBIT/CREDIT types and amounts ($10.00 to $9,500.00).
- **Execution**: Concurrent executor threads dispatch HTTP POST requests simultaneously.
- **Verification**:
  - 100% of requests receive HTTP `202 Accepted`.
  - All 500 records successfully persist in PostgreSQL `ledger_entries`.
  - All 500 records in `transaction-service` reach terminal status `PROCESSED`.
  - No deadlock or race condition in rate-limiting counters.

#### Scenario 2: Velocity Limit Burst & Rejection Audit
- **Vector**: Single account `ACC-BURST-99` submits 20 transactions within a 10-second window.
- **Execution**: Rapid sequential / concurrent dispatch.
- **Verification**:
  - Exactly 5 transactions recorded as `PROCESSED` in PostgreSQL.
  - Exactly 15 transactions recorded as `REJECTED` with reason `VELOCITY_LIMIT_EXCEEDED`.
  - HTTP `GET /transactions/{id}` for all 20 IDs accurately reflects 5 `PROCESSED` and 15 `REJECTED`.
  - Audit trail matches exactly across Kafka events, Postgres rows, and local status stores.

#### Scenario 3: End-to-End Distributed Tracing & Kibana RCA Audit
- **Vector**: Transaction submitted with synthetic business violation (e.g. `amount = 50000.00`) and custom `X-Correlation-ID: rca-audit-uuid-001`.
- **Execution**: Dispatch through HTTP Ingestion.
- **Verification**:
  - Jaeger span tree shows root span (`POST /transactions`), child span (`kafka.produce`), child span (`kafka.consume`), child span (`ledger.validate`), and terminal span (`kafka.produce.outcome`).
  - All spans share identical `traceId`.
  - Rejection event logs contain JSON with `"correlationId": "rca-audit-uuid-001"`, `"status": "REJECTED"`, and `"rejectionReason": "EXCEEDS_MAX_LIMIT_10000"`.

#### Scenario 4: k6 Load Test Concurrency & SLA Enforcement
- **Vector**: Automated k6 load scenario (`load-test/k6-transactions-test.js`) executed with up to 100 virtual users (VUs) ramping over 60 seconds.
- **Execution**: `k6 run load-test/k6-transactions-test.js`.
- **Verification**:
  - `http_req_duration`: p50 < 50ms, p95 < 150ms, p99 < 300ms.
  - `http_req_failed`: rate < 0.01 (< 1% failed requests).
  - Clean ramp-up, peak, and ramp-down phases without memory leaks or unhandled HTTP 500 errors.

---

## 4. Test Runner Commands & CI Matrix

### 4.1 Local & CI Execution Commands
```powershell
# 1. Execute Unit Tests Across All Modules
mvn clean test

# 2. Execute Full Verification (Unit Tests + Testcontainers Integration Tests + JaCoCo Coverage Check)
mvn clean verify

# 3. Execute Only Common Module Unit Tests
mvn test -pl common

# 4. Execute Only Transaction Service Tests
mvn test -pl transaction-service

# 5. Execute Only Ledger Service Tests
mvn test -pl ledger-service

# 6. Generate JaCoCo Coverage Reports
mvn jacoco:report

# 7. Execute k6 Load Test Suite
k6 run load-test/k6-transactions-test.js -e BASE_URL=http://localhost:8080

# 8. Execute k6 Load Test via Docker Container
docker run --rm -i -v "${PWD}/load-test:/load-test" --network="host" grafana/k6 run /load-test/k6-transactions-test.js
```

### 4.2 Pass/Fail Semantics & Gate Criteria
| Verification Level | Tool / Step | Success Criterion | Failure Action |
|---|---|---|---|
| **Compilation & Unit** | `mvn test` | Exit Code 0, 0 test failures, 0 errors | Build halts immediately |
| **Integration & Containers** | `mvn verify` | All Testcontainers tests pass within timeouts | Build fails, dump container logs |
| **JaCoCo Coverage Gate** | `jacoco:check` | Line Coverage >= 80%, Branch Coverage >= 80% | `mvn verify` fails with rule violation |
| **k6 Performance SLA** | `k6 run` | p50 < 50ms, p95 < 150ms, p99 < 300ms, Error < 1% | k6 exits with non-zero exit code |
| **K8s & Docker Manifests** | YAML / Docker build | Multi-stage build exit 0, YAML schema valid | CI pipeline fails on container step |

---

## 5. Artifact Reference Index
- `C:/Users/shaur/Desktop/Projects/FinFlow/PROJECT.md` — Core Architecture & Feature Matrix
- `C:/Users/shaur/Desktop/Projects/FinFlow/.agents/ORIGINAL_REQUEST.md` — Original Specification
- `C:/Users/shaur/Desktop/Projects/FinFlow/TEST_INFRA.md` — This test infrastructure specification
- `C:/Users/shaur/Desktop/Projects/FinFlow/TEST_READY.md` — Test Readiness & Verification Signoff
