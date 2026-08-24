package com.finflow.common.events;

import com.finflow.common.enums.TransactionStatus;
import com.finflow.common.enums.TransactionType;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;

import java.math.BigDecimal;
import java.time.Instant;
import java.util.UUID;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

class TransactionProcessedEventTest {

    @Test
    @DisplayName("Should create successful processed event using factory helper")
    void testSuccessFactory() {
        UUID id = UUID.randomUUID();
        Instant now = Instant.now();
        TransactionProcessedEvent event = TransactionProcessedEvent.success(
                id, "ACC-101", BigDecimal.valueOf(500), "USD", TransactionType.DEBIT, now
        );

        assertThat(event.id()).isEqualTo(id);
        assertThat(event.status()).isEqualTo(TransactionStatus.PROCESSED);
        assertThat(event.rejectionReason()).isNull();
        assertThat(event.processedAt()).isEqualTo(now);
    }

    @Test
    @DisplayName("Should create rejected event using factory helper")
    void testRejectedFactory() {
        UUID id = UUID.randomUUID();
        Instant now = Instant.now();
        TransactionProcessedEvent event = TransactionProcessedEvent.rejected(
                id, "ACC-101", BigDecimal.valueOf(50000), "USD", TransactionType.DEBIT,
                "Amount exceeds maximum transaction threshold", now
        );

        assertThat(event.id()).isEqualTo(id);
        assertThat(event.status()).isEqualTo(TransactionStatus.REJECTED);
        assertThat(event.rejectionReason()).isEqualTo("Amount exceeds maximum transaction threshold");
    }

    @Test
    @DisplayName("Should create processed event from created event")
    void testFromCreated() {
        UUID id = UUID.randomUUID();
        Instant now = Instant.now();
        TransactionCreatedEvent created = new TransactionCreatedEvent(
                id, "ACC-999", BigDecimal.TEN, "GBP", TransactionType.CREDIT, now, TransactionStatus.PENDING
        );

        TransactionProcessedEvent processed = TransactionProcessedEvent.fromCreated(
                created, TransactionStatus.PROCESSED, null, now
        );

        assertThat(processed.id()).isEqualTo(created.id());
        assertThat(processed.accountId()).isEqualTo(created.accountId());
        assertThat(processed.amount()).isEqualTo(created.amount());
        assertThat(processed.currency()).isEqualTo(created.currency());
        assertThat(processed.type()).isEqualTo(created.type());
        assertThat(processed.status()).isEqualTo(TransactionStatus.PROCESSED);

        assertThatThrownBy(() -> TransactionProcessedEvent.fromCreated(null, TransactionStatus.PROCESSED, null, now))
                .isInstanceOf(NullPointerException.class);
    }

    @Test
    @DisplayName("Should validate null constraints in canonical constructor")
    void testNullConstraints() {
        UUID id = UUID.randomUUID();
        Instant now = Instant.now();

        assertThatThrownBy(() -> new TransactionProcessedEvent(null, "ACC-1", BigDecimal.TEN, "USD", TransactionType.DEBIT, TransactionStatus.PROCESSED, null, now))
                .isInstanceOf(NullPointerException.class);
        assertThatThrownBy(() -> new TransactionProcessedEvent(id, null, BigDecimal.TEN, "USD", TransactionType.DEBIT, TransactionStatus.PROCESSED, null, now))
                .isInstanceOf(NullPointerException.class);
        assertThatThrownBy(() -> new TransactionProcessedEvent(id, "ACC-1", null, "USD", TransactionType.DEBIT, TransactionStatus.PROCESSED, null, now))
                .isInstanceOf(NullPointerException.class);
        assertThatThrownBy(() -> new TransactionProcessedEvent(id, "ACC-1", BigDecimal.TEN, null, TransactionType.DEBIT, TransactionStatus.PROCESSED, null, now))
                .isInstanceOf(NullPointerException.class);
        assertThatThrownBy(() -> new TransactionProcessedEvent(id, "ACC-1", BigDecimal.TEN, "USD", null, TransactionStatus.PROCESSED, null, now))
                .isInstanceOf(NullPointerException.class);
        assertThatThrownBy(() -> new TransactionProcessedEvent(id, "ACC-1", BigDecimal.TEN, "USD", TransactionType.DEBIT, null, null, now))
                .isInstanceOf(NullPointerException.class);
        assertThatThrownBy(() -> new TransactionProcessedEvent(id, "ACC-1", BigDecimal.TEN, "USD", TransactionType.DEBIT, TransactionStatus.PROCESSED, null, null))
                .isInstanceOf(NullPointerException.class);
    }

    @Test
    @DisplayName("Should verify equals, hashCode, and toString")
    void testEqualsHashCodeToString() {
        UUID id = UUID.randomUUID();
        Instant now = Instant.now();
        TransactionProcessedEvent e1 = TransactionProcessedEvent.success(id, "ACC-1", BigDecimal.TEN, "USD", TransactionType.DEBIT, now);
        TransactionProcessedEvent e2 = TransactionProcessedEvent.success(id, "ACC-1", BigDecimal.TEN, "USD", TransactionType.DEBIT, now);
        TransactionProcessedEvent diff = TransactionProcessedEvent.rejected(id, "ACC-1", BigDecimal.TEN, "USD", TransactionType.DEBIT, "failed", now);

        assertThat(e1).isEqualTo(e2);
        assertThat(e1.hashCode()).isEqualTo(e2.hashCode());
        assertThat(e1).isNotEqualTo(diff);
        assertThat(e1.toString()).contains("ACC-1").contains("PROCESSED");
    }
}
