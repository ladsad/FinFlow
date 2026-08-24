package com.finflow.transaction.repository;

import com.finflow.common.enums.TransactionStatus;

import java.time.Instant;
import java.util.List;
import java.util.Optional;
import java.util.UUID;

public interface TransactionRepository {

    TransactionRecord save(TransactionRecord record);

    Optional<TransactionRecord> findById(UUID id);

    boolean existsById(UUID id);

    Optional<TransactionRecord> updateStatus(UUID id, TransactionStatus status, String rejectionReason, Instant processedAt);

    List<TransactionRecord> findAll();

    long count();

    void clear();
}
