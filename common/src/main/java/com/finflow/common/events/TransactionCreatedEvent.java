package com.finflow.common.events;

import com.fasterxml.jackson.annotation.JsonFormat;
import com.fasterxml.jackson.annotation.JsonProperty;
import com.finflow.common.dto.TransactionRequest;
import com.finflow.common.enums.TransactionStatus;
import com.finflow.common.enums.TransactionType;

import java.math.BigDecimal;
import java.time.Instant;
import java.util.Objects;
import java.util.UUID;

/**
 * Event published when a new transaction is accepted and queued for processing.
 *
 * @param id Transaction unique identifier (UUID)
 * @param accountId Bank account identifier
 * @param amount Monetary amount
 * @param currency ISO-4217 3-letter currency code
 * @param type DEBIT or CREDIT
 * @param timestamp Time of creation (ISO-8601 UTC)
 * @param status Initial status (PENDING)
 */
public record TransactionCreatedEvent(
        @JsonProperty("id") UUID id,
        @JsonProperty("accountId") String accountId,
        @JsonProperty("amount") BigDecimal amount,
        @JsonProperty("currency") String currency,
        @JsonProperty("type") TransactionType type,
        @JsonProperty("timestamp") @JsonFormat(shape = JsonFormat.Shape.STRING) Instant timestamp,
        @JsonProperty("status") TransactionStatus status
) {
    public TransactionCreatedEvent {
        Objects.requireNonNull(id, "id must not be null");
        Objects.requireNonNull(accountId, "accountId must not be null");
        Objects.requireNonNull(amount, "amount must not be null");
        Objects.requireNonNull(currency, "currency must not be null");
        Objects.requireNonNull(type, "type must not be null");
        Objects.requireNonNull(timestamp, "timestamp must not be null");
        Objects.requireNonNull(status, "status must not be null");
    }

    /**
     * Factory helper to construct an event directly from a TransactionRequest.
     */
    public static TransactionCreatedEvent fromRequest(TransactionRequest request) {
        Objects.requireNonNull(request, "request must not be null");
        return new TransactionCreatedEvent(
                request.getId(),
                request.getAccountId(),
                request.getAmount(),
                request.getCurrency(),
                request.getType(),
                request.getTimestamp(),
                request.getStatus() != null ? request.getStatus() : TransactionStatus.PENDING
        );
    }
}
