package com.finflow.transaction.repository;

import com.finflow.common.dto.TransactionRequest;
import com.finflow.common.dto.TransactionResponse;
import com.finflow.common.enums.TransactionStatus;
import com.finflow.common.enums.TransactionType;

import java.math.BigDecimal;
import java.time.Instant;
import java.util.Objects;
import java.util.UUID;

public class TransactionRecord {

    private final UUID id;
    private final String accountId;
    private final BigDecimal amount;
    private final String currency;
    private final TransactionType type;
    private TransactionStatus status;
    private String rejectionReason;
    private final Instant createdAt;
    private Instant processedAt;
    private Instant updatedAt;

    public TransactionRecord(UUID id, String accountId, BigDecimal amount, String currency,
                             TransactionType type, TransactionStatus status, String rejectionReason,
                             Instant createdAt, Instant processedAt, Instant updatedAt) {
        this.id = Objects.requireNonNull(id, "id must not be null");
        this.accountId = Objects.requireNonNull(accountId, "accountId must not be null");
        this.amount = Objects.requireNonNull(amount, "amount must not be null");
        this.currency = Objects.requireNonNull(currency, "currency must not be null");
        this.type = Objects.requireNonNull(type, "type must not be null");
        this.status = Objects.requireNonNull(status, "status must not be null");
        this.rejectionReason = rejectionReason;
        this.createdAt = Objects.requireNonNull(createdAt, "createdAt must not be null");
        this.processedAt = processedAt;
        this.updatedAt = updatedAt != null ? updatedAt : createdAt;
    }

    public static TransactionRecord fromRequest(TransactionRequest request) {
        Instant now = Instant.now();
        Instant timestamp = request.getTimestamp() != null ? request.getTimestamp() : now;
        return new TransactionRecord(
                request.getId(),
                request.getAccountId(),
                request.getAmount(),
                request.getCurrency(),
                request.getType(),
                TransactionStatus.PENDING,
                null,
                timestamp,
                null,
                now
        );
    }

    public TransactionResponse toResponse() {
        return TransactionResponse.builder()
                .id(id)
                .accountId(accountId)
                .amount(amount)
                .currency(currency)
                .type(type)
                .status(status)
                .rejectionReason(rejectionReason)
                .timestamp(createdAt)
                .processedAt(processedAt)
                .build();
    }

    public UUID getId() {
        return id;
    }

    public String getAccountId() {
        return accountId;
    }

    public BigDecimal getAmount() {
        return amount;
    }

    public String getCurrency() {
        return currency;
    }

    public TransactionType getType() {
        return type;
    }

    public TransactionStatus getStatus() {
        return status;
    }

    public void setStatus(TransactionStatus status) {
        this.status = status;
    }

    public String getRejectionReason() {
        return rejectionReason;
    }

    public void setRejectionReason(String rejectionReason) {
        this.rejectionReason = rejectionReason;
    }

    public Instant getCreatedAt() {
        return createdAt;
    }

    public Instant getProcessedAt() {
        return processedAt;
    }

    public void setProcessedAt(Instant processedAt) {
        this.processedAt = processedAt;
    }

    public Instant getUpdatedAt() {
        return updatedAt;
    }

    public void setUpdatedAt(Instant updatedAt) {
        this.updatedAt = updatedAt;
    }

    @Override
    public boolean equals(Object o) {
        if (this == o) return true;
        if (o == null || getClass() != o.getClass()) return false;
        TransactionRecord that = (TransactionRecord) o;
        return Objects.equals(id, that.id);
    }

    @Override
    public int hashCode() {
        return Objects.hash(id);
    }

    @Override
    public String toString() {
        return "TransactionRecord{" +
                "id=" + id +
                ", accountId='" + accountId + '\'' +
                ", amount=" + amount +
                ", currency='" + currency + '\'' +
                ", type=" + type +
                ", status=" + status +
                ", rejectionReason='" + rejectionReason + '\'' +
                ", createdAt=" + createdAt +
                ", processedAt=" + processedAt +
                ", updatedAt=" + updatedAt +
                '}';
    }
}
