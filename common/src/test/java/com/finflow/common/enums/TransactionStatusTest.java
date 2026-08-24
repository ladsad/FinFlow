package com.finflow.common.enums;

import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;

import static org.assertj.core.api.Assertions.assertThat;

class TransactionStatusTest {

    @Test
    @DisplayName("Should contain PENDING, PROCESSED, and REJECTED")
    void testEnumValues() {
        assertThat(TransactionStatus.values())
                .containsExactly(
                        TransactionStatus.PENDING,
                        TransactionStatus.PROCESSED,
                        TransactionStatus.REJECTED
                );
    }

    @Test
    @DisplayName("Should identify terminal vs non-terminal states")
    void testIsTerminal() {
        assertThat(TransactionStatus.PENDING.isTerminal()).isFalse();
        assertThat(TransactionStatus.PROCESSED.isTerminal()).isTrue();
        assertThat(TransactionStatus.REJECTED.isTerminal()).isTrue();
    }

    @Test
    @DisplayName("Should resolve via valueOf")
    void testValueOf() {
        assertThat(TransactionStatus.valueOf("PENDING")).isEqualTo(TransactionStatus.PENDING);
        assertThat(TransactionStatus.valueOf("PROCESSED")).isEqualTo(TransactionStatus.PROCESSED);
        assertThat(TransactionStatus.valueOf("REJECTED")).isEqualTo(TransactionStatus.REJECTED);
    }
}
