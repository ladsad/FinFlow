package com.finflow.transaction.exception;

import java.util.UUID;

public class DuplicateTransactionException extends RuntimeException {

    private final UUID transactionId;

    public DuplicateTransactionException(UUID transactionId) {
        super("Transaction with ID " + transactionId + " already submitted");
        this.transactionId = transactionId;
    }

    public UUID getTransactionId() {
        return transactionId;
    }
}
