package com.finflow.transaction.service;

import com.finflow.common.dto.TransactionRequest;
import com.finflow.common.dto.TransactionResponse;
import com.finflow.common.enums.TransactionStatus;
import com.finflow.common.enums.TransactionType;
import com.finflow.common.events.TransactionCreatedEvent;
import com.finflow.common.events.TransactionProcessedEvent;
import com.finflow.transaction.exception.DuplicateTransactionException;
import com.finflow.transaction.exception.TransactionNotFoundException;
import com.finflow.transaction.kafka.TransactionProducer;
import com.finflow.transaction.repository.InMemoryTransactionRepository;
import com.finflow.transaction.repository.TransactionRecord;
import com.finflow.transaction.repository.TransactionRepository;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Nested;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.ExtendWith;
import org.mockito.ArgumentCaptor;
import org.mockito.Mock;
import org.mockito.junit.jupiter.MockitoExtension;

import java.math.BigDecimal;
import java.time.Instant;
import java.util.Optional;
import java.util.UUID;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

@ExtendWith(MockitoExtension.class)
class TransactionServiceImplTest {

    @Mock
    private TransactionRepository transactionRepository;

    @Mock
    private TransactionProducer transactionProducer;

    private TransactionServiceImpl transactionService;

    private UUID transactionId;
    private TransactionRequest request;

    @BeforeEach
    void setUp() {
        transactionService = new TransactionServiceImpl(transactionRepository, transactionProducer);
        transactionId = UUID.randomUUID();
        request = TransactionRequest.builder()
                .id(transactionId)
                .accountId("ACC-TEST-100")
                .amount(new BigDecimal("500.00"))
                .currency("USD")
                .type(TransactionType.CREDIT)
                .status(TransactionStatus.PENDING)
                .timestamp(Instant.parse("2026-08-24T10:00:00Z"))
                .build();
    }

    @Nested
    @DisplayName("ingestTransaction()")
    class IngestTransactionTests {

        @Test
        @DisplayName("Should successfully ingest transaction, save PENDING record, and publish Kafka event")
        void shouldIngestSuccessfully() {
            when(transactionRepository.existsById(transactionId)).thenReturn(false);

            TransactionResponse response = transactionService.ingestTransaction(request);

            assertThat(response).isNotNull();
            assertThat(response.getId()).isEqualTo(transactionId);
            assertThat(response.getAccountId()).isEqualTo("ACC-TEST-100");
            assertThat(response.getAmount()).isEqualByComparingTo("500.00");
            assertThat(response.getCurrency()).isEqualTo("USD");
            assertThat(response.getType()).isEqualTo(TransactionType.CREDIT);
            assertThat(response.getStatus()).isEqualTo(TransactionStatus.PENDING);

            ArgumentCaptor<TransactionRecord> recordCaptor = ArgumentCaptor.forClass(TransactionRecord.class);
            verify(transactionRepository).save(recordCaptor.capture());
            TransactionRecord savedRecord = recordCaptor.getValue();
            assertThat(savedRecord.getId()).isEqualTo(transactionId);
            assertThat(savedRecord.getStatus()).isEqualTo(TransactionStatus.PENDING);

            ArgumentCaptor<TransactionCreatedEvent> eventCaptor = ArgumentCaptor.forClass(TransactionCreatedEvent.class);
            verify(transactionProducer).publishTransactionCreated(eventCaptor.capture());
            TransactionCreatedEvent publishedEvent = eventCaptor.getValue();
            assertThat(publishedEvent.id()).isEqualTo(transactionId);
            assertThat(publishedEvent.accountId()).isEqualTo("ACC-TEST-100");
        }

        @Test
        @DisplayName("Should throw DuplicateTransactionException and skip publishing when ID already exists")
        void shouldThrowDuplicateTransactionExceptionWhenExists() {
            when(transactionRepository.existsById(transactionId)).thenReturn(true);

            assertThatThrownBy(() -> transactionService.ingestTransaction(request))
                    .isInstanceOf(DuplicateTransactionException.class)
                    .hasMessageContaining(transactionId.toString());

            verify(transactionRepository, never()).save(any());
            verify(transactionProducer, never()).publishTransactionCreated(any());
        }

        @Test
        @DisplayName("Should throw NullPointerException when request is null")
        void shouldThrowOnNullRequest() {
            assertThatThrownBy(() -> transactionService.ingestTransaction(null))
                    .isInstanceOf(NullPointerException.class);
        }
    }

    @Nested
    @DisplayName("getTransaction()")
    class GetTransactionTests {

        @Test
        @DisplayName("Should return TransactionResponse when record is present in store")
        void shouldReturnTransactionResponseWhenPresent() {
            TransactionRecord record = TransactionRecord.fromRequest(request);
            record.setStatus(TransactionStatus.PROCESSED);
            Instant processedAt = Instant.now();
            record.setProcessedAt(processedAt);

            when(transactionRepository.findById(transactionId)).thenReturn(Optional.of(record));

            TransactionResponse response = transactionService.getTransaction(transactionId);

            assertThat(response).isNotNull();
            assertThat(response.getId()).isEqualTo(transactionId);
            assertThat(response.getStatus()).isEqualTo(TransactionStatus.PROCESSED);
            assertThat(response.getProcessedAt()).isEqualTo(processedAt);
        }

        @Test
        @DisplayName("Should throw TransactionNotFoundException when ID is missing from store")
        void shouldThrowNotFoundWhenMissing() {
            when(transactionRepository.findById(transactionId)).thenReturn(Optional.empty());

            assertThatThrownBy(() -> transactionService.getTransaction(transactionId))
                    .isInstanceOf(TransactionNotFoundException.class)
                    .hasMessageContaining(transactionId.toString());
        }

        @Test
        @DisplayName("Should throw NullPointerException when transaction ID is null")
        void shouldThrowOnNullId() {
            assertThatThrownBy(() -> transactionService.getTransaction(null))
                    .isInstanceOf(NullPointerException.class);
        }
    }

    @Nested
    @DisplayName("updateTransactionStatus()")
    class UpdateStatusTests {

        @Test
        @DisplayName("Should update status in repository on processed event")
        void shouldUpdateStatusInRepository() {
            Instant processedAt = Instant.now();
            TransactionProcessedEvent event = TransactionProcessedEvent.success(
                    transactionId, "ACC-TEST-100", new BigDecimal("500.00"), "USD",
                    TransactionType.CREDIT, processedAt
            );

            TransactionRecord record = TransactionRecord.fromRequest(request);
            when(transactionRepository.updateStatus(transactionId, TransactionStatus.PROCESSED, null, processedAt))
                    .thenReturn(Optional.of(record));

            transactionService.updateTransactionStatus(event);

            verify(transactionRepository).updateStatus(transactionId, TransactionStatus.PROCESSED, null, processedAt);
        }

        @Test
        @DisplayName("Should handle missing record in store on update gracefully")
        void shouldHandleMissingRecordGracefully() {
            Instant processedAt = Instant.now();
            TransactionProcessedEvent event = TransactionProcessedEvent.rejected(
                    transactionId, "ACC-TEST-100", new BigDecimal("500.00"), "USD",
                    TransactionType.CREDIT, "Limit exceeded", processedAt
            );

            when(transactionRepository.updateStatus(transactionId, TransactionStatus.REJECTED, "Limit exceeded", processedAt))
                    .thenReturn(Optional.empty());

            transactionService.updateTransactionStatus(event);

            verify(transactionRepository).updateStatus(transactionId, TransactionStatus.REJECTED, "Limit exceeded", processedAt);
        }

        @Test
        @DisplayName("Should throw NullPointerException when event is null")
        void shouldThrowOnNullEvent() {
            assertThatThrownBy(() -> transactionService.updateTransactionStatus(null))
                    .isInstanceOf(NullPointerException.class);
        }
    }
}
