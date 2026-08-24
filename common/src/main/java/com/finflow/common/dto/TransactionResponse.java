package com.finflow.common.dto;

import com.fasterxml.jackson.annotation.JsonFormat;
import com.fasterxml.jackson.annotation.JsonInclude;
import com.fasterxml.jackson.annotation.JsonProperty;
import com.finflow.common.enums.TransactionStatus;
import com.finflow.common.enums.TransactionType;
import com.finflow.common.events.TransactionCreatedEvent;
import com.finflow.common.events.TransactionProcessedEvent;

import java.math.BigDecimal;
import java.time.Instant;
import java.util.Objects;
import java.util.UUID;

@JsonInclude(JsonInclude.Include.NON_NULL)
public class TransactionResponse {

    @JsonProperty("id")
    private UUID id;

    @JsonProperty("accountId")
    private String accountId;

    @JsonProperty("amount")
    private BigDecimal amount;

    @JsonProperty("currency")
    private String currency;

    @JsonProperty("type")
    private TransactionType type;

    @JsonProperty("status")
    private TransactionStatus status;

    @JsonProperty("rejectionReason")
    private String rejectionReason;

    @JsonProperty("timestamp")
    @JsonFormat(shape = JsonFormat.Shape.STRING)
    private Instant timestamp;

    @JsonProperty("processedAt")
    @JsonFormat(shape = JsonFormat.Shape.STRING)
    private Instant processedAt;

    public TransactionResponse() {
    }

    public TransactionResponse(UUID id, String accountId, BigDecimal amount, String currency,
                               TransactionType type, TransactionStatus status, String rejectionReason,
                               Instant timestamp, Instant processedAt) {
        this.id = id;
        this.accountId = accountId;
        this.amount = amount;
        this.currency = currency;
        this.type = type;
        this.status = status;
        this.rejectionReason = rejectionReason;
        this.timestamp = timestamp;
        this.processedAt = processedAt;
    }

    public UUID getId() {
        return id;
    }

    public void setId(UUID id) {
        this.id = id;
    }

    public String getAccountId() {
        return accountId;
    }

    public void setAccountId(String accountId) {
        this.accountId = accountId;
    }

    public BigDecimal getAmount() {
        return amount;
    }

    public void setAmount(BigDecimal amount) {
        this.amount = amount;
    }

    public String getCurrency() {
        return currency;
    }

    public void setCurrency(String currency) {
        this.currency = currency;
    }

    public TransactionType getType() {
        return type;
    }

    public void setType(TransactionType type) {
        this.type = type;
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

    public Instant getTimestamp() {
        return timestamp;
    }

    public void setTimestamp(Instant timestamp) {
        this.timestamp = timestamp;
    }

    public Instant getProcessedAt() {
        return processedAt;
    }

    public void setProcessedAt(Instant processedAt) {
        this.processedAt = processedAt;
    }

    public static Builder builder() {
        return new Builder();
    }

    public static class Builder {
        private UUID id;
        private String accountId;
        private BigDecimal amount;
        private String currency;
        private TransactionType type;
        private TransactionStatus status;
        private String rejectionReason;
        private Instant timestamp;
        private Instant processedAt;

        public Builder id(UUID id) {
            this.id = id;
            return this;
        }

        public Builder accountId(String accountId) {
            this.accountId = accountId;
            return this;
        }

        public Builder amount(BigDecimal amount) {
            this.amount = amount;
            return this;
        }

        public Builder currency(String currency) {
            this.currency = currency;
            return this;
        }

        public Builder type(TransactionType type) {
            this.type = type;
            return this;
        }

        public Builder status(TransactionStatus status) {
            this.status = status;
            return this;
        }

        public Builder rejectionReason(String rejectionReason) {
            this.rejectionReason = rejectionReason;
            return this;
        }

        public Builder timestamp(Instant timestamp) {
            this.timestamp = timestamp;
            return this;
        }

        public Builder processedAt(Instant processedAt) {
            this.processedAt = processedAt;
            return this;
        }

        public TransactionResponse build() {
            return new TransactionResponse(id, accountId, amount, currency, type, status,
                    rejectionReason, timestamp, processedAt);
        }
    }

    public static TransactionResponse fromCreatedEvent(TransactionCreatedEvent event) {
        return builder()
                .id(event.id())
                .accountId(event.accountId())
                .amount(event.amount())
                .currency(event.currency())
                .type(event.type())
                .status(event.status())
                .timestamp(event.timestamp())
                .build();
    }

    public static TransactionResponse fromProcessedEvent(TransactionProcessedEvent event, Instant createdTimestamp) {
        return builder()
                .id(event.id())
                .accountId(event.accountId())
                .amount(event.amount())
                .currency(event.currency())
                .type(event.type())
                .status(event.status())
                .rejectionReason(event.rejectionReason())
                .timestamp(createdTimestamp)
                .processedAt(event.processedAt())
                .build();
    }

    @Override
    public boolean equals(Object o) {
        if (this == o) return true;
        if (o == null || getClass() != o.getClass()) return false;
        TransactionResponse that = (TransactionResponse) o;
        return Objects.equals(id, that.id) &&
                Objects.equals(accountId, that.accountId) &&
                Objects.equals(amount, that.amount) &&
                Objects.equals(currency, that.currency) &&
                type == that.type &&
                status == that.status &&
                Objects.equals(rejectionReason, that.rejectionReason) &&
                Objects.equals(timestamp, that.timestamp) &&
                Objects.equals(processedAt, that.processedAt);
    }

    @Override
    public int hashCode() {
        return Objects.hash(id, accountId, amount, currency, type, status, rejectionReason, timestamp, processedAt);
    }

    @Override
    public String toString() {
        return "TransactionResponse{" +
                "id=" + id +
                ", accountId='" + accountId + '\'' +
                ", amount=" + amount +
                ", currency='" + currency + '\'' +
                ", type=" + type +
                ", status=" + status +
                ", rejectionReason='" + rejectionReason + '\'' +
                ", timestamp=" + timestamp +
                ", processedAt=" + processedAt +
                '}';
    }
}
