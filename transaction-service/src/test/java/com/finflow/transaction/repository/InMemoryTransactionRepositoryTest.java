package com.finflow.transaction.repository;

import com.finflow.common.dto.TransactionRequest;
import com.finflow.common.enums.TransactionStatus;
import com.finflow.common.enums.TransactionType;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;

import java.math.BigDecimal;
import java.time.Instant;
import java.util.ArrayList;
import java.util.List;
import java.util.Optional;
import java.util.UUID;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.TimeUnit;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

class InMemoryTransactionRepositoryTest {

    private InMemoryTransactionRepository repository;

    @BeforeEach
    void setUp() {
        repository = new InMemoryTransactionRepository();
    }

    @Test
    @DisplayName("Should save and retrieve transaction record by ID")
    void shouldSaveAndFindById() {
        UUID id = UUID.randomUUID();
        TransactionRecord record = createRecord(id, "ACC-01", "100.00", TransactionStatus.PENDING);

        repository.save(record);

        Optional<TransactionRecord> retrieved = repository.findById(id);
        assertThat(retrieved).isPresent();
        assertThat(retrieved.get().getId()).isEqualTo(id);
        assertThat(retrieved.get().getAccountId()).isEqualTo("ACC-01");
        assertThat(retrieved.get().getStatus()).isEqualTo(TransactionStatus.PENDING);
    }

    @Test
    @DisplayName("Should accurately report existsById")
    void shouldReportExistsById() {
        UUID id = UUID.randomUUID();
        assertThat(repository.existsById(id)).isFalse();

        repository.save(createRecord(id, "ACC-01", "100.00", TransactionStatus.PENDING));
        assertThat(repository.existsById(id)).isTrue();
        assertThat(repository.existsById(null)).isFalse();
    }

    @Test
    @DisplayName("Should update status, rejectionReason and processedAt on updateStatus")
    void shouldUpdateStatus() {
        UUID id = UUID.randomUUID();
        repository.save(createRecord(id, "ACC-01", "100.00", TransactionStatus.PENDING));

        Instant processedAt = Instant.now();
        Optional<TransactionRecord> updated = repository.updateStatus(
                id, TransactionStatus.REJECTED, "Limit exceeded", processedAt
        );

        assertThat(updated).isPresent();
        assertThat(updated.get().getStatus()).isEqualTo(TransactionStatus.REJECTED);
        assertThat(updated.get().getRejectionReason()).isEqualTo("Limit exceeded");
        assertThat(updated.get().getProcessedAt()).isEqualTo(processedAt);

        // Verify finding again gets the updated record
        Optional<TransactionRecord> found = repository.findById(id);
        assertThat(found).isPresent();
        assertThat(found.get().getStatus()).isEqualTo(TransactionStatus.REJECTED);
    }

    @Test
    @DisplayName("Should return empty Optional when updating non-existent or null ID")
    void shouldReturnEmptyWhenUpdatingNonExistent() {
        Optional<TransactionRecord> result = repository.updateStatus(
                UUID.randomUUID(), TransactionStatus.PROCESSED, null, Instant.now()
        );
        assertThat(result).isEmpty();

        assertThat(repository.updateStatus(null, TransactionStatus.PROCESSED, null, Instant.now())).isEmpty();
        assertThat(repository.updateStatus(UUID.randomUUID(), null, null, Instant.now())).isEmpty();
    }

    @Test
    @DisplayName("Should return all saved records on findAll and correct count")
    void shouldFindAllAndCount() {
        assertThat(repository.count()).isEqualTo(0);
        assertThat(repository.findAll()).isEmpty();

        repository.save(createRecord(UUID.randomUUID(), "ACC-01", "10.00", TransactionStatus.PENDING));
        repository.save(createRecord(UUID.randomUUID(), "ACC-02", "20.00", TransactionStatus.PENDING));
        repository.save(createRecord(UUID.randomUUID(), "ACC-03", "30.00", TransactionStatus.PENDING));

        assertThat(repository.count()).isEqualTo(3);
        assertThat(repository.findAll()).hasSize(3);

        repository.clear();
        assertThat(repository.count()).isEqualTo(0);
        assertThat(repository.findAll()).isEmpty();
    }

    @Test
    @DisplayName("Should throw IllegalArgumentException when saving null")
    void shouldThrowOnInvalidSave() {
        assertThatThrownBy(() -> repository.save(null))
                .isInstanceOf(IllegalArgumentException.class);
    }

    @Test
    @DisplayName("Should return empty Optional when finding by null ID")
    void shouldReturnEmptyWhenFindingByNullId() {
        assertThat(repository.findById(null)).isEmpty();
    }

    @Test
    @DisplayName("Should set default timestamp on updateStatus when processedAt is null")
    void shouldSetDefaultTimestampOnUpdateStatusWhenProcessedAtNull() {
        UUID id = UUID.randomUUID();
        repository.save(createRecord(id, "ACC-NULL-TIME", "75.00", TransactionStatus.PENDING));

        Optional<TransactionRecord> updated = repository.updateStatus(
                id, TransactionStatus.PROCESSED, null, null
        );

        assertThat(updated).isPresent();
        assertThat(updated.get().getStatus()).isEqualTo(TransactionStatus.PROCESSED);
        assertThat(updated.get().getProcessedAt()).isNotNull();
    }

    @Test
    @DisplayName("Should handle highly concurrent saves and updates without data loss or exceptions")
    void shouldHandleConcurrentAccessSafely() throws InterruptedException {
        int threadCount = 20;
        int operationsPerThread = 50;
        ExecutorService executor = Executors.newFixedThreadPool(threadCount);
        CountDownLatch startLatch = new CountDownLatch(1);
        CountDownLatch doneLatch = new CountDownLatch(threadCount);

        List<UUID> generatedIds = new ArrayList<>();
        for (int i = 0; i < threadCount * operationsPerThread; i++) {
            generatedIds.add(UUID.randomUUID());
        }

        for (int i = 0; i < threadCount; i++) {
            final int threadIdx = i;
            executor.submit(() -> {
                try {
                    startLatch.await();
                    int start = threadIdx * operationsPerThread;
                    int end = start + operationsPerThread;
                    for (int j = start; j < end; j++) {
                        UUID id = generatedIds.get(j);
                        repository.save(createRecord(id, "ACC-" + threadIdx, "100.00", TransactionStatus.PENDING));
                        repository.updateStatus(id, TransactionStatus.PROCESSED, null, Instant.now());
                    }
                } catch (Exception e) {
                    throw new RuntimeException(e);
                } finally {
                    doneLatch.countDown();
                }
            });
        }

        startLatch.countDown();
        boolean completed = doneLatch.await(10, TimeUnit.SECONDS);
        executor.shutdown();

        assertThat(completed).isTrue();
        assertThat(repository.count()).isEqualTo(threadCount * operationsPerThread);
    }

    private TransactionRecord createRecord(UUID id, String accountId, String amount, TransactionStatus status) {
        Instant now = Instant.now();
        return new TransactionRecord(
                id,
                accountId,
                new BigDecimal(amount),
                "USD",
                TransactionType.DEBIT,
                status,
                null,
                now,
                null,
                now
        );
    }
}
