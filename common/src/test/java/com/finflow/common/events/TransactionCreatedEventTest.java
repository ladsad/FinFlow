package com.finflow.common.events;

import com.finflow.common.dto.TransactionRequest;
import com.finflow.common.enums.TransactionStatus;
import com.finflow.common.enums.TransactionType;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;

import java.math.BigDecimal;
import java.time.Instant;
import java.util.UUID;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

class TransactionCreatedEventTest {

    @Test
    @DisplayName("Should successfully construct record and verify components")
    void testConstructorAndAccessors() {
        UUID id = UUID.randomUUID();
        Instant now = Instant.now();
        TransactionCreatedEvent event = new TransactionCreatedEvent(
                id, "ACC-1001", BigDecimal.valueOf(150.50), "USD",
                TransactionType.DEBIT, now, TransactionStatus.PENDING
        );

        assertThat(event.id()).isEqualTo(id);
        assertThat(event.accountId()).isEqualTo("ACC-1001");
        assertThat(event.amount()).isEqualByComparingTo(BigDecimal.valueOf(150.50));
        assertThat(event.currency()).isEqualTo("USD");
        assertThat(event.type()).isEqualTo(TransactionType.DEBIT);
        assertThat(event.timestamp()).isEqualTo(now);
        assertThat(event.status()).isEqualTo(TransactionStatus.PENDING);
    }

    @Test
    @DisplayName("Should enforce null checks in canonical constructor")
    void testNullChecks() {
        UUID id = UUID.randomUUID();
        Instant now = Instant.now();

        assertThatThrownBy(() -> new TransactionCreatedEvent(null, "ACC-1", BigDecimal.TEN, "USD", TransactionType.DEBIT, now, TransactionStatus.PENDING))
                .isInstanceOf(NullPointerException.class);
        assertThatThrownBy(() -> new TransactionCreatedEvent(id, null, BigDecimal.TEN, "USD", TransactionType.DEBIT, now, TransactionStatus.PENDING))
                .isInstanceOf(NullPointerException.class);
        assertThatThrownBy(() -> new TransactionCreatedEvent(id, "ACC-1", null, "USD", TransactionType.DEBIT, now, TransactionStatus.PENDING))
                .isInstanceOf(NullPointerException.class);
        assertThatThrownBy(() -> new TransactionCreatedEvent(id, "ACC-1", BigDecimal.TEN, null, TransactionType.DEBIT, now, TransactionStatus.PENDING))
                .isInstanceOf(NullPointerException.class);
        assertThatThrownBy(() -> new TransactionCreatedEvent(id, "ACC-1", BigDecimal.TEN, "USD", null, now, TransactionStatus.PENDING))
                .isInstanceOf(NullPointerException.class);
        assertThatThrownBy(() -> new TransactionCreatedEvent(id, "ACC-1", BigDecimal.TEN, "USD", TransactionType.DEBIT, null, TransactionStatus.PENDING))
                .isInstanceOf(NullPointerException.class);
        assertThatThrownBy(() -> new TransactionCreatedEvent(id, "ACC-1", BigDecimal.TEN, "USD", TransactionType.DEBIT, now, null))
                .isInstanceOf(NullPointerException.class);
    }

    @Test
    @DisplayName("Should create event from TransactionRequest with explicit and default status")
    void testFromRequest() {
        UUID id = UUID.randomUUID();
        Instant now = Instant.now();
        TransactionRequest req = TransactionRequest.builder()
                .id(id)
                .accountId("ACC-2002")
                .amount(BigDecimal.valueOf(99.99))
                .currency("EUR")
                .type(TransactionType.CREDIT)
                .timestamp(now)
                .status(null)
                .build();

        TransactionCreatedEvent event = TransactionCreatedEvent.fromRequest(req);
        assertThat(event.id()).isEqualTo(id);
        assertThat(event.status()).isEqualTo(TransactionStatus.PENDING);

        req.setStatus(TransactionStatus.PROCESSED);
        TransactionCreatedEvent event2 = TransactionCreatedEvent.fromRequest(req);
        assertThat(event2.status()).isEqualTo(TransactionStatus.PROCESSED);

        assertThatThrownBy(() -> TransactionCreatedEvent.fromRequest(null))
                .isInstanceOf(NullPointerException.class);
    }

    @Test
    @DisplayName("Should satisfy equals, hashCode, and toString contracts")
    void testEqualsHashCodeToString() {
        UUID id = UUID.randomUUID();
        Instant now = Instant.now();
        TransactionCreatedEvent e1 = new TransactionCreatedEvent(id, "ACC-1", BigDecimal.TEN, "USD", TransactionType.DEBIT, now, TransactionStatus.PENDING);
        TransactionCreatedEvent e2 = new TransactionCreatedEvent(id, "ACC-1", BigDecimal.TEN, "USD", TransactionType.DEBIT, now, TransactionStatus.PENDING);
        TransactionCreatedEvent diff = new TransactionCreatedEvent(UUID.randomUUID(), "ACC-2", BigDecimal.ONE, "EUR", TransactionType.CREDIT, now, TransactionStatus.PENDING);

        assertThat(e1).isEqualTo(e2);
        assertThat(e1.hashCode()).isEqualTo(e2.hashCode());
        assertThat(e1).isNotEqualTo(diff);
        assertThat(e1.toString()).contains("ACC-1").contains("USD");
    }
}
