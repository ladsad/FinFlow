package com.finflow.ledger.service;

import com.finflow.common.enums.RejectionReason;
import com.finflow.common.enums.TransactionStatus;
import com.finflow.common.enums.TransactionType;
import com.finflow.common.events.TransactionCreatedEvent;
import com.finflow.ledger.ratelimit.SlidingWindowRateLimiter;
import com.finflow.ledger.repository.LedgerRepository;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Nested;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.ExtendWith;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;
import org.mockito.Mock;
import org.mockito.junit.jupiter.MockitoExtension;

import java.math.BigDecimal;
import java.time.Instant;
import java.util.UUID;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

@ExtendWith(MockitoExtension.class)
class ValidationEngineTest {

    @Mock
    private LedgerRepository ledgerRepository;

    @Mock
    private SlidingWindowRateLimiter rateLimiter;

    private DefaultValidationEngine validationEngine;
    private final BigDecimal maxAmount = new BigDecimal("10000.00");

    @BeforeEach
    void setUp() {
        validationEngine = new DefaultValidationEngine(ledgerRepository, rateLimiter, maxAmount);
    }

    private TransactionCreatedEvent createEvent(UUID id, String accountId, String amount) {
        return new TransactionCreatedEvent(
                id, accountId, new BigDecimal(amount), "USD",
                TransactionType.DEBIT, Instant.now(), TransactionStatus.PENDING
        );
    }

    @Nested
    @DisplayName("Duplicate Transaction Rule")
    class DuplicateRuleTests {

        @Test
        @DisplayName("Should reject transaction if ID already exists in ledger repository")
        void shouldRejectDuplicateTransaction() {
            UUID id = UUID.randomUUID();
            TransactionCreatedEvent event = createEvent(id, "ACC-100", "500.00");
            when(ledgerRepository.existsById(id)).thenReturn(true);

            ValidationResult result = validationEngine.validate(event);

            assertThat(result.isValid()).isFalse();
            assertThat(result.status()).isEqualTo(TransactionStatus.REJECTED);
            assertThat(result.rejectionReason()).isEqualTo(RejectionReason.DUPLICATE_TRANSACTION_ID.getDescription());
            verify(rateLimiter, never()).allowTransaction(any(), any());
        }
    }

    @Nested
    @DisplayName("Amount Boundaries & Validation Rules")
    class AmountValidationTests {

        @ParameterizedTest(name = "Amount <= 0: {0}")
        @ValueSource(strings = {"0.00", "0", "-0.01", "-100.00"})
        @DisplayName("Should reject non-positive amounts (amount <= 0)")
        void shouldRejectNonPositiveAmounts(String amount) {
            UUID id = UUID.randomUUID();
            TransactionCreatedEvent event = createEvent(id, "ACC-100", amount);
            when(ledgerRepository.existsById(id)).thenReturn(false);

            ValidationResult result = validationEngine.validate(event);

            assertThat(result.isValid()).isFalse();
            assertThat(result.status()).isEqualTo(TransactionStatus.REJECTED);
            assertThat(result.rejectionReason()).isEqualTo(RejectionReason.INVALID_AMOUNT_NEGATIVE_OR_ZERO.getDescription());
            verify(rateLimiter, never()).allowTransaction(any(), any());
        }

        @ParameterizedTest(name = "Amount > 10000.00: {0}")
        @ValueSource(strings = {"10000.01", "15000.00", "1000000.00"})
        @DisplayName("Should reject amounts exceeding maximum threshold (10,000.00)")
        void shouldRejectAmountsExceedingLimit(String amount) {
            UUID id = UUID.randomUUID();
            TransactionCreatedEvent event = createEvent(id, "ACC-100", amount);
            when(ledgerRepository.existsById(id)).thenReturn(false);

            ValidationResult result = validationEngine.validate(event);

            assertThat(result.isValid()).isFalse();
            assertThat(result.status()).isEqualTo(TransactionStatus.REJECTED);
            assertThat(result.rejectionReason()).isEqualTo(RejectionReason.EXCEEDS_MAX_AMOUNT_LIMIT.getDescription());
            verify(rateLimiter, never()).allowTransaction(any(), any());
        }

        @Test
        @DisplayName("Should accept exactly 10,000.00 boundary amount")
        void shouldAcceptMaxBoundaryAmount() {
            UUID id = UUID.randomUUID();
            TransactionCreatedEvent event = createEvent(id, "ACC-100", "10000.00");
            when(ledgerRepository.existsById(id)).thenReturn(false);
            when(rateLimiter.allowTransaction(eq("ACC-100"), any())).thenReturn(true);

            ValidationResult result = validationEngine.validate(event);

            assertThat(result.isValid()).isTrue();
            assertThat(result.status()).isEqualTo(TransactionStatus.PROCESSED);
            assertThat(result.rejectionReason()).isNull();
        }
    }

    @Nested
    @DisplayName("Rate Limiter Integration Rule")
    class RateLimiterIntegrationTests {

        @Test
        @DisplayName("Should reject transaction when rateLimiter returns false")
        void shouldRejectWhenRateLimitExceeded() {
            UUID id = UUID.randomUUID();
            TransactionCreatedEvent event = createEvent(id, "ACC-FLOOD", "50.00");
            when(ledgerRepository.existsById(id)).thenReturn(false);
            when(rateLimiter.allowTransaction(eq("ACC-FLOOD"), any())).thenReturn(false);

            ValidationResult result = validationEngine.validate(event);

            assertThat(result.isValid()).isFalse();
            assertThat(result.status()).isEqualTo(TransactionStatus.REJECTED);
            assertThat(result.rejectionReason()).isEqualTo(RejectionReason.RATE_LIMIT_EXCEEDED.getDescription());
        }

        @Test
        @DisplayName("Should pass transaction when all business rules succeed")
        void shouldPassValidTransaction() {
            UUID id = UUID.randomUUID();
            TransactionCreatedEvent event = createEvent(id, "ACC-VALID", "250.75");
            when(ledgerRepository.existsById(id)).thenReturn(false);
            when(rateLimiter.allowTransaction(eq("ACC-VALID"), any())).thenReturn(true);

            ValidationResult result = validationEngine.validate(event);

            assertThat(result.isValid()).isTrue();
            assertThat(result.status()).isEqualTo(TransactionStatus.PROCESSED);
            assertThat(result.rejectionReason()).isNull();
        }
    }

    @Test
    @DisplayName("Should throw NullPointerException when validating null event")
    void shouldThrowOnNullEvent() {
        assertThatThrownBy(() -> validationEngine.validate(null))
                .isInstanceOf(NullPointerException.class);
    }
}
