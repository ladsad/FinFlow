package com.finflow.ledger.service;

import com.finflow.common.enums.RejectionReason;
import com.finflow.common.events.TransactionCreatedEvent;
import com.finflow.ledger.ratelimit.SlidingWindowRateLimiter;
import com.finflow.ledger.repository.LedgerRepository;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.stereotype.Component;

import java.math.BigDecimal;
import java.util.Objects;

@Component
public class DefaultValidationEngine implements ValidationEngine {

    private static final Logger log = LoggerFactory.getLogger(DefaultValidationEngine.class);

    private final LedgerRepository ledgerRepository;
    private final SlidingWindowRateLimiter rateLimiter;
    private final BigDecimal maxAmountLimit;

    public DefaultValidationEngine(
            LedgerRepository ledgerRepository,
            SlidingWindowRateLimiter rateLimiter,
            @Value("${finflow.validation.max-amount:10000.00}") BigDecimal maxAmountLimit
    ) {
        this.ledgerRepository = Objects.requireNonNull(ledgerRepository, "ledgerRepository must not be null");
        this.rateLimiter = Objects.requireNonNull(rateLimiter, "rateLimiter must not be null");
        this.maxAmountLimit = Objects.requireNonNull(maxAmountLimit, "maxAmountLimit must not be null");
    }

    @Override
    public ValidationResult validate(TransactionCreatedEvent event) {
        Objects.requireNonNull(event, "event must not be null");

        // Rule 1: Idempotency / Duplicate Check
        if (ledgerRepository.existsById(event.id())) {
            log.warn("Validation failed: Transaction [{}] already exists in ledger", event.id());
            return ValidationResult.rejected(RejectionReason.DUPLICATE_TRANSACTION_ID);
        }

        // Rule 2: Amount must be strictly greater than zero (reject amount <= 0)
        if (event.amount().compareTo(BigDecimal.ZERO) <= 0) {
            log.warn("Validation failed for transaction [{}]: amount [{}] <= 0", event.id(), event.amount());
            return ValidationResult.rejected(RejectionReason.INVALID_AMOUNT_NEGATIVE_OR_ZERO);
        }

        // Rule 3: Amount must not exceed maximum threshold (reject amount > 10,000.00)
        if (event.amount().compareTo(maxAmountLimit) > 0) {
            log.warn("Validation failed for transaction [{}]: amount [{}] > max limit [{}]",
                    event.id(), event.amount(), maxAmountLimit);
            return ValidationResult.rejected(RejectionReason.EXCEEDS_MAX_AMOUNT_LIMIT);
        }

        // Rule 4: Sliding window rate limit (> 5 transactions per 60s per account)
        if (!rateLimiter.allowTransaction(event.accountId(), event.timestamp())) {
            log.warn("Validation failed for transaction [{}]: rate limit exceeded for account [{}]",
                    event.id(), event.accountId());
            return ValidationResult.rejected(RejectionReason.RATE_LIMIT_EXCEEDED);
        }

        // Rule 5: All checks passed
        log.info("Validation passed for transaction [{}] for account [{}] amount [{}]",
                event.id(), event.accountId(), event.amount());
        return ValidationResult.passed();
    }
}
