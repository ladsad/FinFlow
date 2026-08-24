package com.finflow.common.dto;

import com.fasterxml.jackson.annotation.JsonFormat;
import com.fasterxml.jackson.annotation.JsonProperty;
import com.finflow.common.enums.TransactionStatus;
import com.finflow.common.enums.TransactionType;
import jakarta.validation.constraints.NotBlank;
import jakarta.validation.constraints.NotNull;
import jakarta.validation.constraints.Pattern;
import jakarta.validation.constraints.Size;

import java.math.BigDecimal;
import java.time.Instant;
import java.util.Objects;
import java.util.UUID;

public class TransactionRequest {

    @NotNull(message = "Transaction ID cannot be null")
    @JsonProperty("id")
    private UUID id;

    @NotBlank(message = "Account ID cannot be blank")
    @Size(min = 1, max = 64, message = "Account ID must be between 1 and 64 characters")
    @JsonProperty("accountId")
    private String accountId;

    @NotNull(message = "Amount cannot be null")
    @JsonProperty("amount")
    private BigDecimal amount;

    @NotBlank(message = "Currency cannot be blank")
    @Pattern(regexp = "^[A-Z]{3}$", message = "Currency must be a valid 3-letter ISO-4217 uppercase code")
    @JsonProperty("currency")
    private String currency;

    @NotNull(message = "Transaction type cannot be null")
    @JsonProperty("type")
    private TransactionType type;

    @NotNull(message = "Timestamp cannot be null")
    @JsonFormat(shape = JsonFormat.Shape.STRING)
    @JsonProperty("timestamp")
    private Instant timestamp;

    @NotNull(message = "Transaction status cannot be null")
    @JsonProperty("status")
    private TransactionStatus status;

    public TransactionRequest() {
    }

    public TransactionRequest(UUID id, String accountId, BigDecimal amount, String currency,
                              TransactionType type, Instant timestamp, TransactionStatus status) {
        this.id = id;
        this.accountId = accountId;
        this.amount = amount;
        this.currency = currency;
        this.type = type;
        this.timestamp = timestamp;
        this.status = status;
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

    public Instant getTimestamp() {
        return timestamp;
    }

    public void setTimestamp(Instant timestamp) {
        this.timestamp = timestamp;
    }

    public TransactionStatus getStatus() {
        return status;
    }

    public void setStatus(TransactionStatus status) {
        this.status = status;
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
        private Instant timestamp;
        private TransactionStatus status = TransactionStatus.PENDING;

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

        public Builder timestamp(Instant timestamp) {
            this.timestamp = timestamp;
            return this;
        }

        public Builder status(TransactionStatus status) {
            this.status = status;
            return this;
        }

        public TransactionRequest build() {
            return new TransactionRequest(id, accountId, amount, currency, type, timestamp, status);
        }
    }

    @Override
    public boolean equals(Object o) {
        if (this == o) return true;
        if (o == null || getClass() != o.getClass()) return false;
        TransactionRequest that = (TransactionRequest) o;
        return Objects.equals(id, that.id) &&
                Objects.equals(accountId, that.accountId) &&
                Objects.equals(amount, that.amount) &&
                Objects.equals(currency, that.currency) &&
                type == that.type &&
                Objects.equals(timestamp, that.timestamp) &&
                status == that.status;
    }

    @Override
    public int hashCode() {
        return Objects.hash(id, accountId, amount, currency, type, timestamp, status);
    }

    @Override
    public String toString() {
        return "TransactionRequest{" +
                "id=" + id +
                ", accountId='" + accountId + '\'' +
                ", amount=" + amount +
                ", currency='" + currency + '\'' +
                ", type=" + type +
                ", timestamp=" + timestamp +
                ", status=" + status +
                '}';
    }
}
