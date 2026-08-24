package com.finflow.ledger.kafka;

import com.finflow.common.enums.TransactionStatus;
import com.finflow.common.enums.TransactionType;
import com.finflow.common.events.TransactionCreatedEvent;
import com.finflow.ledger.service.LedgerService;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.ExtendWith;
import org.mockito.Mock;
import org.mockito.junit.jupiter.MockitoExtension;

import java.math.BigDecimal;
import java.time.Instant;
import java.util.UUID;

import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.mockito.Mockito.doThrow;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.verify;

@ExtendWith(MockitoExtension.class)
class TransactionCreatedConsumerTest {

    @Mock
    private LedgerService ledgerService;

    private TransactionCreatedConsumer consumer;

    @BeforeEach
    void setUp() {
        consumer = new TransactionCreatedConsumer(ledgerService);
    }

    @Test
    @DisplayName("Should delegate consumed TransactionCreatedEvent to ledgerService.processTransaction")
    void shouldConsumeAndProcess() {
        UUID id = UUID.randomUUID();
        TransactionCreatedEvent event = new TransactionCreatedEvent(
                id, "ACC-01", new BigDecimal("100.00"), "USD",
                TransactionType.DEBIT, Instant.now(), TransactionStatus.PENDING
        );

        consumer.consumeTransactionCreated(event);

        verify(ledgerService).processTransaction(event);
    }

    @Test
    @DisplayName("Should ignore null event without throwing exception")
    void shouldIgnoreNullEvent() {
        consumer.consumeTransactionCreated(null);

        verify(ledgerService, never()).processTransaction(null);
    }

    @Test
    @DisplayName("Should propagate exception if ledgerService fails")
    void shouldPropagateException() {
        UUID id = UUID.randomUUID();
        TransactionCreatedEvent event = new TransactionCreatedEvent(
                id, "ACC-01", new BigDecimal("100.00"), "USD",
                TransactionType.DEBIT, Instant.now(), TransactionStatus.PENDING
        );

        doThrow(new RuntimeException("Database error during ledger insertion"))
                .when(ledgerService).processTransaction(event);

        assertThatThrownBy(() -> consumer.consumeTransactionCreated(event))
                .isInstanceOf(RuntimeException.class)
                .hasMessageContaining("Database error");
    }
}
