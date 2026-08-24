package com.finflow.common.dto;

import com.finflow.common.enums.TransactionStatus;
import com.finflow.common.enums.TransactionType;
import com.finflow.common.events.TransactionCreatedEvent;
import com.finflow.common.events.TransactionProcessedEvent;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;

import java.math.BigDecimal;
import java.time.Instant;
import java.util.UUID;

import static org.assertj.core.api.Assertions.assertThat;

class TransactionResponseTest {

    @Test
    @DisplayName("Should construct with getters, setters, and builder")
    void testGettersSettersAndBuilder() {
        UUID id = UUID.randomUUID();
        Instant now = Instant.now();
        Instant processed = now.plusMillis(120);

        TransactionResponse resp = TransactionResponse.builder()
                .id(id)
                .accountId("ACC-888")
                .amount(BigDecimal.valueOf(123.45))
                .currency("USD")
                .type(TransactionType.DEBIT)
                .status(TransactionStatus.PROCESSED)
                .rejectionReason(null)
                .timestamp(now)
                .processedAt(processed)
                .build();

        assertThat(resp.getId()).isEqualTo(id);
        assertThat(resp.getAccountId()).isEqualTo("ACC-888");
        assertThat(resp.getAmount()).isEqualTo(BigDecimal.valueOf(123.45));
        assertThat(resp.getCurrency()).isEqualTo("USD");
        assertThat(resp.getType()).isEqualTo(TransactionType.DEBIT);
        assertThat(resp.getStatus()).isEqualTo(TransactionStatus.PROCESSED);
        assertThat(resp.getRejectionReason()).isNull();
        assertThat(resp.getTimestamp()).isEqualTo(now);
        assertThat(resp.getProcessedAt()).isEqualTo(processed);

        // Test setters
        resp.setRejectionReason("Some reason");
        assertThat(resp.getRejectionReason()).isEqualTo("Some reason");
    }

    @Test
    @DisplayName("Should construct from TransactionCreatedEvent")
    void testFromCreatedEvent() {
        UUID id = UUID.randomUUID();
        Instant now = Instant.now();
        TransactionCreatedEvent created = new TransactionCreatedEvent(
                id, "ACC-101", BigDecimal.TEN, "EUR", TransactionType.CREDIT, now, TransactionStatus.PENDING
        );

        TransactionResponse resp = TransactionResponse.fromCreatedEvent(created);
        assertThat(resp.getId()).isEqualTo(id);
        assertThat(resp.getAccountId()).isEqualTo("ACC-101");
        assertThat(resp.getStatus()).isEqualTo(TransactionStatus.PENDING);
        assertThat(resp.getProcessedAt()).isNull();
    }

    @Test
    @DisplayName("Should construct from TransactionProcessedEvent")
    void testFromProcessedEvent() {
        UUID id = UUID.randomUUID();
        Instant created = Instant.now();
        Instant processed = created.plusMillis(50);
        TransactionProcessedEvent event = TransactionProcessedEvent.rejected(
                id, "ACC-101", BigDecimal.TEN, "EUR", TransactionType.CREDIT, "Limit exceeded", processed
        );

        TransactionResponse resp = TransactionResponse.fromProcessedEvent(event, created);
        assertThat(resp.getId()).isEqualTo(id);
        assertThat(resp.getStatus()).isEqualTo(TransactionStatus.REJECTED);
        assertThat(resp.getRejectionReason()).isEqualTo("Limit exceeded");
        assertThat(resp.getTimestamp()).isEqualTo(created);
        assertThat(resp.getProcessedAt()).isEqualTo(processed);
    }

    @Test
    @DisplayName("Should verify full equals and hashCode branch coverage")
    void testEqualsAndHashCode() {
        UUID id1 = UUID.randomUUID();
        UUID id2 = UUID.randomUUID();
        Instant now = Instant.now();

        TransactionResponse r1 = new TransactionResponse(id1, "ACC-1", BigDecimal.TEN, "USD", TransactionType.DEBIT, TransactionStatus.PROCESSED, null, now, now);
        TransactionResponse r2 = new TransactionResponse(id1, "ACC-1", BigDecimal.TEN, "USD", TransactionType.DEBIT, TransactionStatus.PROCESSED, null, now, now);
        TransactionResponse rDiff = new TransactionResponse(id2, "ACC-2", BigDecimal.ONE, "EUR", TransactionType.CREDIT, TransactionStatus.REJECTED, "err", now, now);

        assertThat(r1.equals(r1)).isTrue();
        assertThat(r1.equals(null)).isFalse();
        assertThat(r1.equals("other")).isFalse();
        assertThat(r1).isEqualTo(r2);
        assertThat(r1.hashCode()).isEqualTo(r2.hashCode());
        assertThat(r1).isNotEqualTo(rDiff);
        assertThat(r1.toString()).contains("ACC-1").contains("PROCESSED");
    }
}
