package com.finflow.ledger.service;

import com.fasterxml.jackson.core.JsonProcessingException;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.databind.SerializationFeature;
import com.fasterxml.jackson.datatype.jsr310.JavaTimeModule;
import com.finflow.common.enums.TransactionStatus;
import com.finflow.common.enums.TransactionType;
import com.finflow.common.events.TransactionCreatedEvent;
import com.finflow.common.events.TransactionProcessedEvent;
import com.finflow.ledger.entity.LedgerEntry;
import com.finflow.ledger.entity.OutboxEvent;
import com.finflow.ledger.entity.OutboxStatus;
import com.finflow.ledger.repository.LedgerRepository;
import com.finflow.ledger.repository.OutboxEventRepository;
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
import static org.mockito.Mockito.doThrow;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.spy;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

@ExtendWith(MockitoExtension.class)
class LedgerServiceImplTest {

    private static final String PROCESSED_TOPIC = "transactions.processed";

    @Mock
    private ValidationEngine validationEngine;

    @Mock
    private LedgerRepository ledgerRepository;

    @Mock
    private OutboxEventRepository outboxEventRepository;

    private ObjectMapper objectMapper;
    private LedgerServiceImpl ledgerService;

    @BeforeEach
    void setUp() {
        objectMapper = new ObjectMapper()
                .registerModule(new JavaTimeModule())
                .disable(SerializationFeature.WRITE_DATES_AS_TIMESTAMPS);
        ledgerService = new LedgerServiceImpl(
                validationEngine, ledgerRepository, outboxEventRepository, objectMapper, PROCESSED_TOPIC);
    }

    @Test
    @DisplayName("Should process valid transaction, save PROCESSED entry, and persist outbox event")
    void shouldProcessValidTransaction() throws Exception {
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

        ArgumentCaptor<OutboxEvent> outboxCaptor = ArgumentCaptor.forClass(OutboxEvent.class);
        verify(outboxEventRepository).save(outboxCaptor.capture());
        OutboxEvent savedOutbox = outboxCaptor.getValue();
        assertThat(savedOutbox.getId()).isNotNull();
        assertThat(savedOutbox.getAggregateId()).isEqualTo(id);
        assertThat(savedOutbox.getPartitionKey()).isEqualTo("ACC-01");
        assertThat(savedOutbox.getTopic()).isEqualTo(PROCESSED_TOPIC);
        assertThat(savedOutbox.getEventType()).isEqualTo(TransactionProcessedEvent.class.getName());
        assertThat(savedOutbox.getStatus()).isEqualTo(OutboxStatus.PENDING);
        assertThat(savedOutbox.getRetryCount()).isZero();
        assertThat(savedOutbox.getSentAt()).isNull();
        assertThat(objectMapper.readValue(savedOutbox.getPayload(), TransactionProcessedEvent.class))
                .isEqualTo(result);
    }

    @Test
    @DisplayName("Should process rejected transaction, save REJECTED entry with reason, and persist outbox event")
    void shouldProcessRejectedTransaction() throws Exception {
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

        ArgumentCaptor<OutboxEvent> outboxCaptor = ArgumentCaptor.forClass(OutboxEvent.class);
        verify(outboxEventRepository).save(outboxCaptor.capture());
        OutboxEvent savedOutbox = outboxCaptor.getValue();
        assertThat(savedOutbox.getId()).isNotNull();
        assertThat(savedOutbox.getAggregateId()).isEqualTo(id);
        assertThat(savedOutbox.getPartitionKey()).isEqualTo("ACC-01");
        assertThat(savedOutbox.getTopic()).isEqualTo(PROCESSED_TOPIC);
        assertThat(savedOutbox.getEventType()).isEqualTo(TransactionProcessedEvent.class.getName());
        assertThat(savedOutbox.getStatus()).isEqualTo(OutboxStatus.PENDING);
        assertThat(savedOutbox.getRetryCount()).isZero();
        assertThat(savedOutbox.getSentAt()).isNull();
        assertThat(objectMapper.readValue(savedOutbox.getPayload(), TransactionProcessedEvent.class))
                .isEqualTo(result);
    }

    @Test
    @DisplayName("Should wrap JsonProcessingException in IllegalStateException and not save outbox event")
    void shouldWrapJsonProcessingExceptionAndNotSaveOutbox() throws Exception {
        ObjectMapper spiedMapper = spy(objectMapper);
        LedgerServiceImpl serviceWithSpy = new LedgerServiceImpl(
                validationEngine, ledgerRepository, outboxEventRepository, spiedMapper, PROCESSED_TOPIC);

        UUID id = UUID.randomUUID();
        Instant now = Instant.parse("2026-08-24T10:00:00Z");
        TransactionCreatedEvent event = new TransactionCreatedEvent(
                id, "ACC-01", new BigDecimal("500.00"), "USD",
                TransactionType.DEBIT, now, TransactionStatus.PENDING
        );

        when(validationEngine.validate(event)).thenReturn(ValidationResult.passed());
        doThrow(new JsonProcessingException("Serialization failure") {})
                .when(spiedMapper).writeValueAsString(any(TransactionProcessedEvent.class));

        assertThatThrownBy(() -> serviceWithSpy.processTransaction(event))
                .isInstanceOf(IllegalStateException.class)
                .hasMessageContaining(id.toString())
                .hasCauseInstanceOf(JsonProcessingException.class);

        verify(outboxEventRepository, never()).save(any());
    }

    @Test
    @DisplayName("Should throw NullPointerException when event is null")
    void shouldThrowOnNullEvent() {
        assertThatThrownBy(() -> ledgerService.processTransaction(null))
                .isInstanceOf(NullPointerException.class);
    }
}
