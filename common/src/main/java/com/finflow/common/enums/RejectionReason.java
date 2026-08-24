package com.finflow.common.enums;

import java.util.Arrays;
import java.util.Optional;

/**
 * Standard business rule violation reasons when a transaction is rejected by the ledger engine.
 */
public enum RejectionReason {
    INVALID_AMOUNT_NEGATIVE_OR_ZERO("Amount must be strictly greater than zero."),
    EXCEEDS_MAX_AMOUNT_LIMIT("Amount exceeds maximum transaction threshold of 10,000.00."),
    RATE_LIMIT_EXCEEDED("Rate limit exceeded: more than 5 transactions within 60s sliding window for account."),
    DUPLICATE_TRANSACTION_ID("Transaction with the specified ID already exists."),
    INVALID_PAYLOAD("Malformed transaction payload or unsupported currency/type.");

    private final String description;

    RejectionReason(String description) {
        this.description = description;
    }

    public String getDescription() {
        return description;
    }

    /**
     * Looks up a RejectionReason enum by its exact descriptive message.
     *
     * @param description The rejection description
     * @return Optional containing the matched RejectionReason, or empty if not found
     */
    public static Optional<RejectionReason> fromDescription(String description) {
        if (description == null || description.isBlank()) {
            return Optional.empty();
        }
        return Arrays.stream(values())
                .filter(reason -> reason.description.equalsIgnoreCase(description.trim()))
                .findFirst();
    }
}
