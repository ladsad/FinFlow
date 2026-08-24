package com.finflow.transaction.kafka;

import com.finflow.common.enums.TransactionStatus;
import com.finflow.common.enums.TransactionType;
import com.finflow.common.events.TransactionProcessedEvent;
import com.finflow.transaction.service.TransactionService;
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
class TransactionProcessedConsumerTest {

    @Mock
    private TransactionService transactionService;

    private TransactionProcessedConsumer consumer;

    @BeforeEach
    void setUp() {
        consumer = new TransactionProcessedConsumer(transactionService);
    }

    @Test
    @DisplayName("Should delegate consumed TransactionProcessedEvent to transactionService.updateTransactionStatus")
    void shouldConsumeAndDelegate() {
        UUID id = UUID.randomUUID();
        TransactionProcessedEvent event = TransactionProcessedEvent.success(
                id, "ACC-01", new BigDecimal("150.00"), "USD",
                TransactionType.DEBIT, Instant.now()
        );

        consumer.consumeTransactionProcessed(event);

        verify(transactionService).updateTransactionStatus(event);
    }

    @Test
    @DisplayName("Should ignore null event without throwing exception")
    void shouldIgnoreNullEvent() {
        consumer.consumeTransactionProcessed(null);

        verify(transactionService, never()).updateTransactionStatus(null);
    }

    @Test
    @DisplayName("Should propagate exception if transactionService throws")
    void shouldPropagateException() {
        UUID id = UUID.randomUUID();
        TransactionProcessedEvent event = TransactionProcessedEvent.success(
                id, "ACC-01", new BigDecimal("150.00"), "USD",
                TransactionType.DEBIT, Instant.now()
        );

        doThrow(new RuntimeException("Database error during status update"))
                .when(transactionService).updateTransactionStatus(event);

        assertThatThrownBy(() -> consumer.consumeTransactionProcessed(event))
                .isInstanceOf(RuntimeException.class)
                .hasMessageContaining("Database error");
    }
}
