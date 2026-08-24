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
