package com.finflow.ledger.service;

import com.finflow.common.enums.RejectionReason;
import com.finflow.common.enums.TransactionStatus;

public record ValidationResult(
        boolean isValid,
        TransactionStatus status,
        String rejectionReason
) {
    public static ValidationResult passed() {
        return new ValidationResult(true, TransactionStatus.PROCESSED, null);
    }

    public static ValidationResult rejected(RejectionReason reason) {
        return new ValidationResult(false, TransactionStatus.REJECTED, reason.getDescription());
    }

    public static ValidationResult rejected(String reason) {
        return new ValidationResult(false, TransactionStatus.REJECTED, reason);
    }
}
