package com.finflow.common.enums;

/**
 * Represents the lifecycle state of a transaction in FinFlow.
 */
public enum TransactionStatus {
    PENDING,
    PROCESSED,
    REJECTED;

    /**
     * Determines if this status represents a completed/terminal state.
     *
     * @return true if PROCESSED or REJECTED, false otherwise.
     */
    public boolean isTerminal() {
        return this == PROCESSED || this == REJECTED;
    }
}
