package com.finflow.transaction.repository;

import com.finflow.common.enums.TransactionStatus;
import org.springframework.stereotype.Repository;

import java.time.Instant;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.UUID;
import java.util.concurrent.ConcurrentHashMap;

@Repository
public class InMemoryTransactionRepository implements TransactionRepository {

    private final Map<UUID, TransactionRecord> store = new ConcurrentHashMap<>();

    @Override
    public TransactionRecord save(TransactionRecord record) {
        if (record == null || record.getId() == null) {
            throw new IllegalArgumentException("TransactionRecord and its ID must not be null");
        }
        store.put(record.getId(), record);
        return record;
    }

    @Override
    public Optional<TransactionRecord> findById(UUID id) {
        if (id == null) {
            return Optional.empty();
        }
        return Optional.ofNullable(store.get(id));
    }

    @Override
    public boolean existsById(UUID id) {
        if (id == null) {
            return false;
        }
        return store.containsKey(id);
    }

    @Override
    public Optional<TransactionRecord> updateStatus(UUID id, TransactionStatus status, String rejectionReason, Instant processedAt) {
        if (id == null || status == null) {
            return Optional.empty();
        }
        return Optional.ofNullable(store.computeIfPresent(id, (k, existing) -> {
            existing.setStatus(status);
            existing.setRejectionReason(rejectionReason);
            existing.setProcessedAt(processedAt != null ? processedAt : Instant.now());
            existing.setUpdatedAt(Instant.now());
            return existing;
        }));
    }

    @Override
    public List<TransactionRecord> findAll() {
        return new ArrayList<>(store.values());
    }

    @Override
    public long count() {
        return store.size();
    }

    @Override
    public void clear() {
        store.clear();
    }
}
