# FinFlow Operations Runbook

## Kubernetes Deployment (k8s/)

The `k8s/` directory contains numbered manifests to guarantee deployment order.

### Initial Deployment
```bash
# 1. Namespaces, ConfigMaps, Secrets
kubectl apply -f k8s/00-namespace.yaml
kubectl apply -f k8s/01-configmap.yaml
kubectl apply -f k8s/02-secret.yaml

# 2. Stateful Infrastructure
kubectl apply -f k8s/10-postgres.yaml
kubectl apply -f k8s/11-kafka.yaml
kubectl apply -f k8s/12-jaeger.yaml
kubectl apply -f k8s/13-elk.yaml

# 3. Microservices
kubectl apply -f k8s/20-transaction-service.yaml
kubectl apply -f k8s/21-ledger-service.yaml
```

## Scaling Services

### Transaction Service
The transaction service is stateless and can be scaled horizontally.
```bash
kubectl scale deployment transaction-service -n finflow --replicas=3
```

### Ledger Service
The ledger service processes messages sequentially per `accountId` based on Kafka partitioning. You can scale it up, but it must not exceed the number of Kafka partitions for `transactions.created` (default is 3) to ensure effective parallelism.
```bash
kubectl scale deployment ledger-service -n finflow --replicas=3
```

## Disaster Recovery & Troubleshooting

### 1. Pods CrashLoopBackOff
- **Symptom**: `transaction-service` or `ledger-service` failing to start.
- **Action**: Check Readiness/Liveness probes. Ensure Kafka and Postgres are fully initialized.
  ```bash
  kubectl describe pod <pod-name> -n finflow
  kubectl logs <pod-name> -n finflow
  ```

### 2. Kafka Consumer Lag
- **Symptom**: Transactions stuck in `PENDING` state.
- **Action**: Verify `ledger-service` is consuming messages.
  Check consumer group offsets (exec into Kafka pod):
  ```bash
  kafka-consumer-groups.sh --bootstrap-server localhost:9092 --describe --group ledger-group
  ```
  If lag is high, scale `ledger-service` up to the maximum partition count (3).

### 3. Database Connection Pool Exhaustion
- **Symptom**: `ledger-service` logs show `HikariPool - Connection is not available`.
- **Action**: Increase `spring.datasource.hikari.maximum-pool-size` in ConfigMap and restart pods, or vertically scale PostgreSQL resources.
