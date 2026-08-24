package com.finflow.ledger.service;

import com.finflow.common.enums.TransactionStatus;
import com.finflow.common.enums.TransactionType;
import com.finflow.common.events.TransactionCreatedEvent;
import com.finflow.common.events.TransactionProcessedEvent;
import com.finflow.ledger.entity.LedgerEntry;
import com.finflow.ledger.kafka.TransactionProcessedProducer;
import com.finflow.ledger.repository.LedgerRepository;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.ExtendWith;
import org.mockito.ArgumentCaptor;
import org.mockito.Mock;
import org.mockito.junit.jupiter.MockitoExtension;

import java.math.BigDecimal;
import java.time.Instant;
import java.util.UUID;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

@ExtendWith(MockitoExtension.class)
class LedgerServiceImplTest {

    @Mock
    private ValidationEngine validationEngine;

    @Mock
    private LedgerRepository ledgerRepository;

    @Mock
    private TransactionProcessedProducer transactionProcessedProducer;

    private LedgerServiceImpl ledgerService;

    @BeforeEach
    void setUp() {
        ledgerService = new LedgerServiceImpl(validationEngine, ledgerRepository, transactionProcessedProducer);
    }

    @Test
    @DisplayName("Should process valid transaction, save PROCESSED entry, and publish outcome")
    void shouldProcessValidTransaction() {
        UUID id = UUID.randomUUID();
        Instant now = Instant.parse("2026-08-24T10:00:00Z");
        TransactionCreatedEvent event = new TransactionCreatedEvent(
                id, "ACC-01", new BigDecimal("500.00"), "USD",
                TransactionType.DEBIT, now, TransactionStatus.PENDING
        );

        when(validationEngine.validate(event)).thenReturn(ValidationResult.passed());

        TransactionProcessedEvent result = ledgerService.processTransaction(event);

        assertThat(result).isNotNull();
        assertThat(result.id()).isEqualTo(id);
        assertThat(result.status()).isEqualTo(TransactionStatus.PROCESSED);
        assertThat(result.rejectionReason()).isNull();
        assertThat(result.processedAt()).isNotNull();

        ArgumentCaptor<LedgerEntry> entryCaptor = ArgumentCaptor.forClass(LedgerEntry.class);
        verify(ledgerRepository).save(entryCaptor.capture());
        LedgerEntry savedEntry = entryCaptor.getValue();
        assertThat(savedEntry.getId()).isEqualTo(id);
        assertThat(savedEntry.getStatus()).isEqualTo(TransactionStatus.PROCESSED);
        assertThat(savedEntry.getRejectionReason()).isNull();

        verify(transactionProcessedProducer).publishTransactionProcessed(result);
    }

    @Test
    @DisplayName("Should process rejected transaction, save REJECTED entry with reason, and publish outcome")
    void shouldProcessRejectedTransaction() {
        UUID id = UUID.randomUUID();
        Instant now = Instant.parse("2026-08-24T10:00:00Z");
        TransactionCreatedEvent event = new TransactionCreatedEvent(
                id, "ACC-01", new BigDecimal("15000.00"), "USD",
                TransactionType.DEBIT, now, TransactionStatus.PENDING
        );

        when(validationEngine.validate(event))
                .thenReturn(ValidationResult.rejected("Amount exceeds maximum transaction threshold of 10,000.00."));

        TransactionProcessedEvent result = ledgerService.processTransaction(event);

        assertThat(result).isNotNull();
        assertThat(result.id()).isEqualTo(id);
        assertThat(result.status()).isEqualTo(TransactionStatus.REJECTED);
        assertThat(result.rejectionReason()).isEqualTo("Amount exceeds maximum transaction threshold of 10,000.00.");

        ArgumentCaptor<LedgerEntry> entryCaptor = ArgumentCaptor.forClass(LedgerEntry.class);
        verify(ledgerRepository).save(entryCaptor.capture());
        LedgerEntry savedEntry = entryCaptor.getValue();
        assertThat(savedEntry.getId()).isEqualTo(id);
        assertThat(savedEntry.getStatus()).isEqualTo(TransactionStatus.REJECTED);
        assertThat(savedEntry.getRejectionReason()).contains("Amount exceeds maximum");

        verify(transactionProcessedProducer).publishTransactionProcessed(result);
    }

    @Test
    @DisplayName("Should throw NullPointerException when event is null")
    void shouldThrowOnNullEvent() {
        assertThatThrownBy(() -> ledgerService.processTransaction(null))
                .isInstanceOf(NullPointerException.class);
    }
}
