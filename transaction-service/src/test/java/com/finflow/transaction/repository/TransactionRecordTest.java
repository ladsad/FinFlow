package com.finflow.transaction.repository;

import com.finflow.common.dto.TransactionRequest;
import com.finflow.common.dto.TransactionResponse;
import com.finflow.common.enums.TransactionStatus;
import com.finflow.common.enums.TransactionType;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;

import java.math.BigDecimal;
import java.time.Instant;
import java.util.UUID;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

class TransactionRecordTest {

    @Test
    @DisplayName("Should correctly instantiate via constructor with all parameters")
    void testConstructorAndGetters() {
        UUID id = UUID.randomUUID();
        String accountId = "ACC-001";
        BigDecimal amount = new BigDecimal("150.00");
        Instant createdAt = Instant.parse("2026-08-24T10:00:00Z");
        Instant processedAt = Instant.parse("2026-08-24T10:00:05Z");
        Instant updatedAt = Instant.parse("2026-08-24T10:00:10Z");

        TransactionRecord record = new TransactionRecord(
                id, accountId, amount, "USD", TransactionType.DEBIT,
                TransactionStatus.PROCESSED, "None", createdAt, processedAt, updatedAt
        );

        assertThat(record.getId()).isEqualTo(id);
        assertThat(record.getAccountId()).isEqualTo(accountId);
        assertThat(record.getAmount()).isEqualByComparingTo(amount);
        assertThat(record.getCurrency()).isEqualTo("USD");
        assertThat(record.getType()).isEqualTo(TransactionType.DEBIT);
        assertThat(record.getStatus()).isEqualTo(TransactionStatus.PROCESSED);
        assertThat(record.getRejectionReason()).isEqualTo("None");
        assertThat(record.getCreatedAt()).isEqualTo(createdAt);
        assertThat(record.getProcessedAt()).isEqualTo(processedAt);
        assertThat(record.getUpdatedAt()).isEqualTo(updatedAt);
    }

    @Test
    @DisplayName("Should use createdAt as updatedAt fallback when updatedAt is null")
    void testConstructorNullUpdatedAtFallback() {
        UUID id = UUID.randomUUID();
        Instant createdAt = Instant.parse("2026-08-24T10:00:00Z");

        TransactionRecord record = new TransactionRecord(
                id, "ACC-001", new BigDecimal("150.00"), "USD", TransactionType.DEBIT,
                TransactionStatus.PENDING, null, createdAt, null, null
        );

        assertThat(record.getUpdatedAt()).isEqualTo(createdAt);
        assertThat(record.getProcessedAt()).isNull();
    }

    @Test
    @DisplayName("Should throw NullPointerException when required constructor fields are null")
    void testConstructorNullValidation() {
        UUID id = UUID.randomUUID();
        Instant now = Instant.now();

        assertThatThrownBy(() -> new TransactionRecord(null, "ACC-001", BigDecimal.TEN, "USD", TransactionType.DEBIT, TransactionStatus.PENDING, null, now, null, now))
                .isInstanceOf(NullPointerException.class);
        assertThatThrownBy(() -> new TransactionRecord(id, null, BigDecimal.TEN, "USD", TransactionType.DEBIT, TransactionStatus.PENDING, null, now, null, now))
                .isInstanceOf(NullPointerException.class);
        assertThatThrownBy(() -> new TransactionRecord(id, "ACC-001", null, "USD", TransactionType.DEBIT, TransactionStatus.PENDING, null, now, null, now))
                .isInstanceOf(NullPointerException.class);
        assertThatThrownBy(() -> new TransactionRecord(id, "ACC-001", BigDecimal.TEN, null, TransactionType.DEBIT, TransactionStatus.PENDING, null, now, null, now))
                .isInstanceOf(NullPointerException.class);
        assertThatThrownBy(() -> new TransactionRecord(id, "ACC-001", BigDecimal.TEN, "USD", null, TransactionStatus.PENDING, null, now, null, now))
                .isInstanceOf(NullPointerException.class);
        assertThatThrownBy(() -> new TransactionRecord(id, "ACC-001", BigDecimal.TEN, "USD", TransactionType.DEBIT, null, null, now, null, now))
                .isInstanceOf(NullPointerException.class);
        assertThatThrownBy(() -> new TransactionRecord(id, "ACC-001", BigDecimal.TEN, "USD", TransactionType.DEBIT, TransactionStatus.PENDING, null, null, null, now))
                .isInstanceOf(NullPointerException.class);
    }

    @Test
    @DisplayName("Should create TransactionRecord from TransactionRequest with timestamp or fallback")
    void testFromRequest() {
        UUID id = UUID.randomUUID();
        Instant timestamp = Instant.parse("2026-08-24T11:00:00Z");
        TransactionRequest reqWithTime = TransactionRequest.builder()
                .id(id)
                .accountId("ACC-REQ-1")
                .amount(new BigDecimal("99.99"))
                .currency("EUR")
                .type(TransactionType.CREDIT)
                .status(TransactionStatus.PENDING)
                .timestamp(timestamp)
                .build();

        TransactionRecord record1 = TransactionRecord.fromRequest(reqWithTime);
        assertThat(record1.getId()).isEqualTo(id);
        assertThat(record1.getCreatedAt()).isEqualTo(timestamp);
        assertThat(record1.getStatus()).isEqualTo(TransactionStatus.PENDING);

        TransactionRequest reqNullTime = TransactionRequest.builder()
                .id(id)
                .accountId("ACC-REQ-2")
                .amount(new BigDecimal("50.00"))
                .currency("USD")
                .type(TransactionType.DEBIT)
                .status(TransactionStatus.PENDING)
                .timestamp(null)
                .build();

        TransactionRecord record2 = TransactionRecord.fromRequest(reqNullTime);
        assertThat(record2.getId()).isEqualTo(id);
        assertThat(record2.getCreatedAt()).isNotNull();
    }

    @Test
    @DisplayName("Should convert to TransactionResponse correctly")
    void testToResponse() {
        UUID id = UUID.randomUUID();
        Instant createdAt = Instant.parse("2026-08-24T10:00:00Z");
        Instant processedAt = Instant.parse("2026-08-24T10:00:05Z");

        TransactionRecord record = new TransactionRecord(
                id, "ACC-RESP", new BigDecimal("300.00"), "GBP", TransactionType.CREDIT,
                TransactionStatus.PROCESSED, null, createdAt, processedAt, createdAt
        );

        TransactionResponse response = record.toResponse();
        assertThat(response.getId()).isEqualTo(id);
        assertThat(response.getAccountId()).isEqualTo("ACC-RESP");
        assertThat(response.getAmount()).isEqualByComparingTo("300.00");
        assertThat(response.getCurrency()).isEqualTo("GBP");
        assertThat(response.getType()).isEqualTo(TransactionType.CREDIT);
        assertThat(response.getStatus()).isEqualTo(TransactionStatus.PROCESSED);
        assertThat(response.getTimestamp()).isEqualTo(createdAt);
        assertThat(response.getProcessedAt()).isEqualTo(processedAt);
    }

    @Test
    @DisplayName("Should support mutator methods")
    void testSetters() {
        UUID id = UUID.randomUUID();
        Instant now = Instant.now();
        TransactionRecord record = new TransactionRecord(
                id, "ACC-SET", BigDecimal.ONE, "USD", TransactionType.DEBIT,
                TransactionStatus.PENDING, null, now, null, now
        );

        record.setStatus(TransactionStatus.REJECTED);
        record.setRejectionReason("EXCEEDS_MAX_AMOUNT_LIMIT");
        Instant processed = Instant.now();
        record.setProcessedAt(processed);
        Instant updated = Instant.now();
        record.setUpdatedAt(updated);

        assertThat(record.getStatus()).isEqualTo(TransactionStatus.REJECTED);
        assertThat(record.getRejectionReason()).isEqualTo("EXCEEDS_MAX_AMOUNT_LIMIT");
        assertThat(record.getProcessedAt()).isEqualTo(processed);
        assertThat(record.getUpdatedAt()).isEqualTo(updated);
    }

    @Test
    @DisplayName("Should adhere to equals and hashCode contract")
    void testEqualsAndHashCode() {
        UUID id1 = UUID.randomUUID();
        UUID id2 = UUID.randomUUID();
        Instant now = Instant.now();

        TransactionRecord record1 = new TransactionRecord(
                id1, "ACC-EQ", BigDecimal.TEN, "USD", TransactionType.DEBIT,
                TransactionStatus.PENDING, null, now, null, now
        );
        TransactionRecord record1Same = new TransactionRecord(
                id1, "ACC-EQ-DIFF", BigDecimal.ONE, "EUR", TransactionType.CREDIT,
                TransactionStatus.PROCESSED, "reason", now, now, now
        );
        TransactionRecord record2 = new TransactionRecord(
                id2, "ACC-EQ", BigDecimal.TEN, "USD", TransactionType.DEBIT,
                TransactionStatus.PENDING, null, now, null, now
        );

        // Same reference
        assertThat(record1.equals(record1)).isTrue();
        // Same ID
        assertThat(record1.equals(record1Same)).isTrue();
        assertThat(record1.hashCode()).isEqualTo(record1Same.hashCode());

        // Null comparison
        assertThat(record1.equals(null)).isFalse();
        // Different type
        assertThat(record1.equals("Some String")).isFalse();
        // Different ID
        assertThat(record1.equals(record2)).isFalse();
    }

    @Test
    @DisplayName("Should produce informative toString representation")
    void testToString() {
        UUID id = UUID.randomUUID();
        Instant now = Instant.now();
        TransactionRecord record = new TransactionRecord(
                id, "ACC-STR", BigDecimal.TEN, "USD", TransactionType.DEBIT,
                TransactionStatus.PENDING, null, now, null, now
        );

        String str = record.toString();
        assertThat(str).contains("TransactionRecord");
        assertThat(str).contains(id.toString());
        assertThat(str).contains("ACC-STR");
    }
}
