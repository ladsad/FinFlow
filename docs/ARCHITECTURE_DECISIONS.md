# Architecture Decision Records (ADR)

## ADR-001: Event-Driven Asynchronous Processing
**Date**: 2026-08-24
- **Context**: Financial transactions require strict validation but also high throughput and decoupling to prevent ingestion bottlenecks.
- **Decision**: Implement a decoupled architecture using Apache Kafka. `transaction-service` acts as an ingestion gateway, and `ledger-service` acts as a backend processor.
- **Consequences**: Increases system complexity (eventual consistency) but significantly improves ingestion throughput and fault tolerance.

## ADR-002: Kafka KRaft Mode
**Date**: 2026-08-24
- **Context**: Traditional Kafka requires ZooKeeper, increasing infrastructure overhead.
- **Decision**: Use Apache Kafka 3.7.0 in KRaft (Kafka Raft) mode.
- **Consequences**: Removes ZooKeeper dependency, simplifying `docker-compose` and Kubernetes deployments while providing faster controller failovers.

## ADR-003: Postgres for Ledger Persistence
**Date**: 2026-08-24
- **Context**: Financial ledgers require strict ACID compliance and precision.
- **Decision**: Use PostgreSQL 16 with `NUMERIC(18,4)` for monetary amounts.
- **Consequences**: Guarantees no floating-point rounding errors and ensures robust transaction consistency during concurrent validation.

## ADR-004: In-Memory Sliding Window Rate Limiting
**Date**: 2026-08-24
- **Context**: Need to prevent abuse (velocity checks: max 5 tx / 60s per account).
- **Decision**: Implemented an in-memory `SlidingWindowRateLimiter` utilizing `ConcurrentHashMap` and `Deque` in the ledger service.
- **Consequences**: Extremely fast evaluation without external dependencies (like Redis), though state is lost on service restart (acceptable for demo/portfolio scope).

## ADR-005: Multi-Stage Alpine Docker Images
**Date**: 2026-08-24
- **Context**: Container size and security footprint must be minimal.
- **Decision**: Use Spring Boot `layertools` alongside `eclipse-temurin:21-jre-alpine` with a non-root `appuser`.
- **Consequences**: Reduces image size to ~190MB, accelerates rebuilds via cached dependency layers, and adheres to basic security hardening.

## ADR-006: Transactional Outbox Pattern with `FOR UPDATE SKIP LOCKED`
**Date**: 2026-11-27
- **Context**: `LedgerServiceImpl.processTransaction()` previously performed an inline dual-write (`ledgerRepository.save()` + `kafkaTemplate.send()`), risking committed ledger entries with missing `transactions.processed` events during broker outages or crashes.
- **Decision**: Persist `LedgerEntry` and `OutboxEvent` (`PENDING`, with an independent UUID PK so duplicate transaction rejections do not collide) inside one `@Transactional` boundary. Relay via `@Scheduled(fixedDelay)` `OutboxRelay` using `SELECT ... WHERE status = 'PENDING' ORDER BY created_at ASC LIMIT 100 FOR UPDATE SKIP LOCKED` (backed by partial index `idx_outbox_pending_created`), pipelined sends with synchronous `.get(timeout)` confirmation, fail-fast break on transient broker unavailability (checking both thrown exceptions and `future.isCompletedExceptionally()`), and explicit `__TypeId__` header via a dedicated `StringSerializer` `outboxKafkaTemplate` with `observationEnabled=false` (avoiding Spring Kafka 3.2's `KafkaTemplate.observeSend()` 30s `KafkaAdmin.clusterId()` blocking timeout during cold-start broker outages).
- **Consequences**: Guarantees at-least-once delivery across multi-replica K8s deployments (`replicas: 2`) without exhausting HikariCP; incurs a ~7% throughput tax under 150-VU local load.

## ADR-007: Flyway Schema Migrations & Hibernate `validate` Mode
**Date**: 2026-11-27
- **Context**: `spring.jpa.hibernate.ddl-auto: update` and duplicate DDL in `docker/postgres/init.sql` created drift risk and non-deterministic schema evolution.
- **Decision**: Adopt Flyway 10 (`flyway-core` + `flyway-database-postgresql`) as the sole DDL authority (`V1__create_ledger_entries_table.sql`, `V2__create_outbox_events.sql`), remove `docker/postgres/init.sql`, and enforce `spring.jpa.hibernate.ddl-auto: validate` everywhere (`application.yml` and `docker-compose.yml`).
- **Consequences**: Schema mismatches fail fast at boot; Flyway locking ensures safe concurrent startup across K8s replicas.

## ADR-008: Kafka Consumer Poison-Pill Protection & Dead-Letter Topic
**Date**: 2026-11-27
- **Context**: `enable-auto-commit: true` with no `DefaultErrorHandler` risked silent message drops or consumer-group stalls on malformed payloads or transient DB errors.
- **Decision**: Switch the consumer to `enable-auto-commit: false` + `AckMode.RECORD`, provision `transactions.created.DLT` (3 partitions), and configure `DefaultErrorHandler` with `ExponentialBackOffWithMaxRetries(3)` + `DeadLetterPublishingRecoverer` backed by a dedicated `dltKafkaTemplate` using `DelegatingByTypeSerializer` (`byte[]` -> `ByteArraySerializer`, `String` -> `StringSerializer`, `Object` -> `JsonSerializer(objectMapper)`).
- **Consequences**: Malformed raw bytes route immediately to DLT without blocking subsequent valid events on the same partition; transient failures retry 3x with backoff before DLT routing, and both `byte[]` and POJO (`Instant`) records serialize cleanly to DLT.
