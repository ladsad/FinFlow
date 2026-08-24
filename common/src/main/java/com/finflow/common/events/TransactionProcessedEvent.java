package com.finflow.common.events;

import com.fasterxml.jackson.annotation.JsonFormat;
import com.fasterxml.jackson.annotation.JsonProperty;
import com.finflow.common.enums.TransactionStatus;
import com.finflow.common.enums.TransactionType;

import java.math.BigDecimal;
import java.time.Instant;
import java.util.Objects;
import java.util.UUID;

/**
 * Event published after the ledger engine completes validation and persistence.
 *
 * @param id Transaction unique identifier (UUID)
 * @param accountId Bank account identifier
 * @param amount Monetary amount
 * @param currency ISO-4217 3-letter currency code
 * @param type DEBIT or CREDIT
 * @param status Outcome status (PROCESSED or REJECTED)
 * @param rejectionReason Description of failure if REJECTED, null if PROCESSED
 * @param processedAt Completion timestamp (ISO-8601 UTC)
 */
public record TransactionProcessedEvent(
        @JsonProperty("id") UUID id,
        @JsonProperty("accountId") String accountId,
        @JsonProperty("amount") BigDecimal amount,
        @JsonProperty("currency") String currency,
        @JsonProperty("type") TransactionType type,
        @JsonProperty("status") TransactionStatus status,
        @JsonProperty("rejectionReason") String rejectionReason,
        @JsonProperty("processedAt") @JsonFormat(shape = JsonFormat.Shape.STRING) Instant processedAt
) {
    public TransactionProcessedEvent {
        Objects.requireNonNull(id, "id must not be null");
        Objects.requireNonNull(accountId, "accountId must not be null");
        Objects.requireNonNull(amount, "amount must not be null");
        Objects.requireNonNull(currency, "currency must not be null");
        Objects.requireNonNull(type, "type must not be null");
        Objects.requireNonNull(status, "status must not be null");
        Objects.requireNonNull(processedAt, "processedAt must not be null");
    }

    /**
     * Factory method for successful transactions.
     */
    public static TransactionProcessedEvent success(
            UUID id,
            String accountId,
            BigDecimal amount,
            String currency,
            TransactionType type,
            Instant processedAt
    ) {
        return new TransactionProcessedEvent(
                id, accountId, amount, currency, type,
                TransactionStatus.PROCESSED, null, processedAt
        );
    }

    /**
     * Factory method for rejected transactions.
     */
    public static TransactionProcessedEvent rejected(
            UUID id,
            String accountId,
            BigDecimal amount,
            String currency,
            TransactionType type,
            String rejectionReason,
            Instant processedAt
    ) {
        return new TransactionProcessedEvent(
                id, accountId, amount, currency, type,
                TransactionStatus.REJECTED, rejectionReason, processedAt
        );
    }

    /**
     * Convenience factory method to construct from a TransactionCreatedEvent.
     */
    public static TransactionProcessedEvent fromCreated(
            TransactionCreatedEvent created,
            TransactionStatus status,
            String rejectionReason,
            Instant processedAt
    ) {
        Objects.requireNonNull(created, "created event must not be null");
        return new TransactionProcessedEvent(
                created.id(),
                created.accountId(),
                created.amount(),
                created.currency(),
                created.type(),
                status,
                rejectionReason,
                processedAt
        );
    }
}
