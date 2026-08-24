package com.finflow.ledger.repository;

import com.finflow.ledger.entity.LedgerEntry;
import org.springframework.data.jpa.repository.JpaRepository;
import org.springframework.stereotype.Repository;

import java.time.Instant;
import java.util.List;
import java.util.UUID;

@Repository
public interface LedgerRepository extends JpaRepository<LedgerEntry, UUID> {

    List<LedgerEntry> findByAccountId(String accountId);

    long countByAccountIdAndCreatedAtGreaterThanEqual(String accountId, Instant threshold);
}
