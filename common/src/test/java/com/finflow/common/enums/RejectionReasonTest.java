package com.finflow.common.enums;

import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.NullAndEmptySource;
import org.junit.jupiter.params.provider.ValueSource;

import java.util.Optional;

import static org.assertj.core.api.Assertions.assertThat;

class RejectionReasonTest {

    @Test
    @DisplayName("Should contain all expected rejection reasons with descriptions")
    void testDescriptions() {
        for (RejectionReason reason : RejectionReason.values()) {
            assertThat(reason.getDescription()).isNotBlank();
        }
        assertThat(RejectionReason.INVALID_AMOUNT_NEGATIVE_OR_ZERO.getDescription())
                .isEqualTo("Amount must be strictly greater than zero.");
        assertThat(RejectionReason.EXCEEDS_MAX_AMOUNT_LIMIT.getDescription())
                .isEqualTo("Amount exceeds maximum transaction threshold of 10,000.00.");
        assertThat(RejectionReason.RATE_LIMIT_EXCEEDED.getDescription())
                .isEqualTo("Rate limit exceeded: more than 5 transactions within 60s sliding window for account.");
        assertThat(RejectionReason.DUPLICATE_TRANSACTION_ID.getDescription())
                .isEqualTo("Transaction with the specified ID already exists.");
        assertThat(RejectionReason.INVALID_PAYLOAD.getDescription())
                .isEqualTo("Malformed transaction payload or unsupported currency/type.");
    }

    @Test
    @DisplayName("Should find enum by description case-insensitively and with whitespace")
    void testFromDescriptionSuccess() {
        Optional<RejectionReason> found = RejectionReason.fromDescription("  amount must be strictly greater than zero.  ");
        assertThat(found).contains(RejectionReason.INVALID_AMOUNT_NEGATIVE_OR_ZERO);

        found = RejectionReason.fromDescription("Amount exceeds maximum transaction threshold of 10,000.00.");
        assertThat(found).contains(RejectionReason.EXCEEDS_MAX_AMOUNT_LIMIT);
    }

    @ParameterizedTest
    @NullAndEmptySource
    @ValueSource(strings = {"   ", "Unknown reason text", "Another non-existent description"})
    @DisplayName("Should return empty Optional for null, empty, blank, or invalid descriptions")
    void testFromDescriptionNotFound(String input) {
        assertThat(RejectionReason.fromDescription(input)).isEmpty();
    }
}
