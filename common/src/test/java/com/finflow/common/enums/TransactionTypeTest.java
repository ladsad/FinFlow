package com.finflow.common.enums;

import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;

import static org.assertj.core.api.Assertions.assertThat;

class TransactionTypeTest {

    @Test
    @DisplayName("Should contain all expected transaction types")
    void testEnumValues() {
        assertThat(TransactionType.values())
                .containsExactly(TransactionType.DEBIT, TransactionType.CREDIT);
    }

    @Test
    @DisplayName("Should correctly resolve from valueOf")
    void testValueOf() {
        assertThat(TransactionType.valueOf("DEBIT")).isEqualTo(TransactionType.DEBIT);
        assertThat(TransactionType.valueOf("CREDIT")).isEqualTo(TransactionType.CREDIT);
    }
}
