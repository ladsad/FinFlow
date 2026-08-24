package com.finflow.ledger.entity;

import com.finflow.common.enums.TransactionStatus;
import com.finflow.common.enums.TransactionType;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;

import java.math.BigDecimal;
import java.time.Instant;
import java.util.UUID;

import static org.assertj.core.api.Assertions.assertThat;

class LedgerEntryTest {

    @Test
    @DisplayName("Should test full builder, getters, setters, equals, hashCode and toString of LedgerEntry")
    void testLedgerEntryModel() {
        UUID id = UUID.randomUUID();
        Instant createdAt = Instant.parse("2026-08-24T10:00:00Z");
        Instant processedAt = Instant.parse("2026-08-24T10:00:01Z");

        LedgerEntry entry = LedgerEntry.builder()
                .id(id)
                .accountId("ACC-ENT-1")
                .amount(new BigDecimal("123.4500"))
                .currency("EUR")
                .type(TransactionType.CREDIT)
                .status(TransactionStatus.PROCESSED)
                .rejectionReason(null)
                .createdAt(createdAt)
                .processedAt(processedAt)
                .build();

        assertThat(entry.getId()).isEqualTo(id);
        assertThat(entry.getAccountId()).isEqualTo("ACC-ENT-1");
        assertThat(entry.getAmount()).isEqualByComparingTo("123.45");
        assertThat(entry.getCurrency()).isEqualTo("EUR");
        assertThat(entry.getType()).isEqualTo(TransactionType.CREDIT);
        assertThat(entry.getStatus()).isEqualTo(TransactionStatus.PROCESSED);
        assertThat(entry.getRejectionReason()).isNull();
        assertThat(entry.getCreatedAt()).isEqualTo(createdAt);
        assertThat(entry.getProcessedAt()).isEqualTo(processedAt);

        // Mutators
        entry.setStatus(TransactionStatus.REJECTED);
        entry.setRejectionReason("Limit exceeded");
        entry.setAmount(new BigDecimal("200.00"));
        entry.setCurrency("USD");
        entry.setType(TransactionType.DEBIT);
        entry.setAccountId("ACC-ENT-2");
        entry.setCreatedAt(createdAt.plusSeconds(10));
        entry.setProcessedAt(processedAt.plusSeconds(10));

        assertThat(entry.getStatus()).isEqualTo(TransactionStatus.REJECTED);
        assertThat(entry.getRejectionReason()).isEqualTo("Limit exceeded");
        assertThat(entry.getAmount()).isEqualByComparingTo("200.00");
        assertThat(entry.getCurrency()).isEqualTo("USD");
        assertThat(entry.getType()).isEqualTo(TransactionType.DEBIT);
        assertThat(entry.getAccountId()).isEqualTo("ACC-ENT-2");

        // Equals & HashCode
        LedgerEntry sameIdEntry = new LedgerEntry();
        sameIdEntry.setId(id);
        assertThat(entry).isEqualTo(sameIdEntry);
        assertThat(entry.hashCode()).isEqualTo(sameIdEntry.hashCode());

        LedgerEntry diffIdEntry = new LedgerEntry();
        diffIdEntry.setId(UUID.randomUUID());
        assertThat(entry).isNotEqualTo(diffIdEntry);
        assertThat(entry).isNotEqualTo(null);
        assertThat(entry).isNotEqualTo(new Object());

        // ToString
        assertThat(entry.toString()).contains(id.toString()).contains("ACC-ENT-2");
    }
}
