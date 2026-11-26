package com.finflow.ledger.outbox;

import com.finflow.ledger.entity.OutboxEvent;
import com.finflow.ledger.entity.OutboxStatus;
import com.finflow.ledger.repository.OutboxEventRepository;
import org.apache.kafka.clients.producer.ProducerRecord;
import org.apache.kafka.common.errors.InvalidTopicException;
import org.apache.kafka.common.errors.RecordTooLargeException;
import org.apache.kafka.common.errors.SerializationException;
import org.apache.kafka.common.header.Header;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.ExtendWith;
import org.mockito.ArgumentCaptor;
import org.mockito.Mock;
import org.mockito.junit.jupiter.MockitoExtension;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.kafka.support.SendResult;
import org.springframework.kafka.support.mapping.AbstractJavaTypeMapper;
import org.springframework.transaction.support.TransactionCallback;
import org.springframework.transaction.support.TransactionTemplate;

import java.nio.charset.StandardCharsets;
import java.time.Instant;
import java.util.List;
import java.util.UUID;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;

import static org.assertj.core.api.Assertions.assertThat;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyLong;
import static org.mockito.Mockito.lenient;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.times;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

@ExtendWith(MockitoExtension.class)
class OutboxRelayTest {

    private static final int BATCH_SIZE = 2;
    private static final long SEND_TIMEOUT_MS = 5000L;
    private static final int MAX_BATCHES_PER_POLL = 3;

    @Mock
    private OutboxEventRepository outboxEventRepository;

    @Mock
    private KafkaTemplate<String, String> outboxKafkaTemplate;

    @Mock
    private TransactionTemplate transactionTemplate;

    private OutboxRelay outboxRelay;

    @BeforeEach
    void setUp() {
        lenient().when(transactionTemplate.execute(any())).thenAnswer(
                inv -> ((TransactionCallback<?>) inv.getArgument(0)).doInTransaction(null)
        );
        outboxRelay = new OutboxRelay(
                outboxEventRepository,
                outboxKafkaTemplate,
                transactionTemplate,
                BATCH_SIZE,
                SEND_TIMEOUT_MS,
                MAX_BATCHES_PER_POLL
        );
    }

    private OutboxEvent pendingEvent(String partitionKey, String topic, String eventType, String payload) {
        return OutboxEvent.builder()
                .id(UUID.randomUUID())
                .aggregateId(UUID.randomUUID())
                .partitionKey(partitionKey)
                .topic(topic)
                .eventType(eventType)
                .payload(payload)
                .status(OutboxStatus.PENDING)
                .retryCount(0)
                .createdAt(Instant.now())
                .build();
    }

    @Test
    @DisplayName("Empty batch performs no Kafka sends and no saveAll")
    void emptyBatchDoesNothing() {
        when(outboxEventRepository.findPendingForUpdateSkipLocked(BATCH_SIZE)).thenReturn(List.of());

        outboxRelay.pollAndPublish();

        verify(outboxEventRepository, times(1)).findPendingForUpdateSkipLocked(BATCH_SIZE);
        verify(outboxKafkaTemplate, never()).send(any(ProducerRecord.class));
        verify(outboxEventRepository, never()).saveAll(any());
    }

    @Test
    @DisplayName("Happy path sends ProducerRecords with __TypeId__ header, marks SENT, and saves all")
    @SuppressWarnings("unchecked")
    void happyPathPublishesAndMarksSent() {
        OutboxEvent e1 = pendingEvent("ACC-1", "transaction.processed", "com.finflow.common.event.TransactionProcessedEvent", "{\"id\":1}");
        OutboxEvent e2 = pendingEvent("ACC-2", "transaction.rejected", "com.finflow.common.event.TransactionRejectedEvent", "{\"id\":2}");

        when(outboxEventRepository.findPendingForUpdateSkipLocked(BATCH_SIZE))
                .thenReturn(List.of(e1, e2))
                .thenReturn(List.of());
        when(outboxKafkaTemplate.send(any(ProducerRecord.class)))
                .thenReturn(CompletableFuture.completedFuture(mock(SendResult.class)));

        outboxRelay.pollAndPublish();

        ArgumentCaptor<ProducerRecord<String, String>> recordCaptor = ArgumentCaptor.forClass(ProducerRecord.class);
        verify(outboxKafkaTemplate, times(2)).send(recordCaptor.capture());

        List<ProducerRecord<String, String>> captured = recordCaptor.getAllValues();
        assertProducerRecordMatches(captured.get(0), e1);
        assertProducerRecordMatches(captured.get(1), e2);

        assertThat(e1.getStatus()).isEqualTo(OutboxStatus.SENT);
        assertThat(e1.getSentAt()).isNotNull();
        assertThat(e1.getLastError()).isNull();

        assertThat(e2.getStatus()).isEqualTo(OutboxStatus.SENT);
        assertThat(e2.getSentAt()).isNotNull();
        assertThat(e2.getLastError()).isNull();

        verify(outboxEventRepository, times(1)).saveAll(List.of(e1, e2));
    }

    @Test
    @DisplayName("Drain loop stops when a batch returns fewer than batchSize events")
    @SuppressWarnings("unchecked")
    void drainLoopStopsOnPartialBatch() {
        OutboxEvent e1 = pendingEvent("ACC-1", "t", "TypeA", "{}");
        OutboxEvent e2 = pendingEvent("ACC-2", "t", "TypeA", "{}");
        OutboxEvent e3 = pendingEvent("ACC-3", "t", "TypeA", "{}");

        when(outboxEventRepository.findPendingForUpdateSkipLocked(BATCH_SIZE))
                .thenReturn(List.of(e1, e2))
                .thenReturn(List.of(e3));
        when(outboxKafkaTemplate.send(any(ProducerRecord.class)))
                .thenReturn(CompletableFuture.completedFuture(mock(SendResult.class)));

        outboxRelay.pollAndPublish();

        verify(outboxEventRepository, times(2)).findPendingForUpdateSkipLocked(BATCH_SIZE);
        verify(outboxKafkaTemplate, times(3)).send(any(ProducerRecord.class));
        verify(outboxEventRepository, times(2)).saveAll(any());
    }

    @Test
    @DisplayName("Drain loop caps at maxBatchesPerPoll when every batch is full")
    @SuppressWarnings("unchecked")
    void drainLoopStopsAtMaxBatchesPerPoll() {
        when(outboxEventRepository.findPendingForUpdateSkipLocked(BATCH_SIZE))
                .thenAnswer(inv -> List.of(
                        pendingEvent("ACC-1", "t", "TypeA", "{}"),
                        pendingEvent("ACC-2", "t", "TypeA", "{}")
                ));
        when(outboxKafkaTemplate.send(any(ProducerRecord.class)))
                .thenReturn(CompletableFuture.completedFuture(mock(SendResult.class)));

        outboxRelay.pollAndPublish();

        verify(outboxEventRepository, times(MAX_BATCHES_PER_POLL)).findPendingForUpdateSkipLocked(BATCH_SIZE);
        verify(outboxKafkaTemplate, times(MAX_BATCHES_PER_POLL * BATCH_SIZE)).send(any(ProducerRecord.class));
        verify(outboxEventRepository, times(MAX_BATCHES_PER_POLL)).saveAll(any());
    }

    @Test
    @DisplayName("Synchronous transient send() failure keeps event 1 PENDING, skips event 2, and stops draining")
    @SuppressWarnings("unchecked")
    void syncTransientSendFailureStopsBatchAndDrain() {
        OutboxEvent e1 = pendingEvent("ACC-1", "t", "TypeA", "{}");
        OutboxEvent e2 = pendingEvent("ACC-2", "t", "TypeA", "{}");

        when(outboxEventRepository.findPendingForUpdateSkipLocked(BATCH_SIZE)).thenReturn(List.of(e1, e2));
        when(outboxKafkaTemplate.send(any(ProducerRecord.class))).thenThrow(new RuntimeException("broker down"));

        outboxRelay.pollAndPublish();

        verify(outboxKafkaTemplate, times(1)).send(any(ProducerRecord.class));
        verify(outboxEventRepository, times(1)).findPendingForUpdateSkipLocked(BATCH_SIZE);
        verify(outboxEventRepository, times(1)).saveAll(List.of(e1, e2));

        assertThat(e1.getStatus()).isEqualTo(OutboxStatus.PENDING);
        assertThat(e1.getRetryCount()).isEqualTo(1);
        assertThat(e1.getLastError()).isEqualTo("broker down");

        assertThat(e2.getStatus()).isEqualTo(OutboxStatus.PENDING);
        assertThat(e2.getRetryCount()).isEqualTo(0);
    }

    @Test
    @DisplayName("Synchronous non-retriable SerializationException marks event 1 FAILED and sends event 2")
    @SuppressWarnings("unchecked")
    void syncNonRetriableSendFailureMarksFailedAndContinues() {
        OutboxEvent e1 = pendingEvent("ACC-1", "t", "TypeA", "{}");
        OutboxEvent e2 = pendingEvent("ACC-2", "t", "TypeA", "{}");

        when(outboxEventRepository.findPendingForUpdateSkipLocked(BATCH_SIZE))
                .thenReturn(List.of(e1, e2))
                .thenReturn(List.of());
        when(outboxKafkaTemplate.send(any(ProducerRecord.class)))
                .thenThrow(new SerializationException("bad payload"))
                .thenReturn(CompletableFuture.completedFuture(mock(SendResult.class)));

        outboxRelay.pollAndPublish();

        assertThat(e1.getStatus()).isEqualTo(OutboxStatus.FAILED);
        assertThat(e1.getRetryCount()).isEqualTo(1);
        assertThat(e1.getLastError()).isEqualTo("bad payload");

        assertThat(e2.getStatus()).isEqualTo(OutboxStatus.SENT);
        assertThat(e2.getSentAt()).isNotNull();

        verify(outboxEventRepository, times(1)).saveAll(List.of(e1, e2));
    }

    @Test
    @DisplayName("Async transient ExecutionException keeps event 1 PENDING, falls back on blank/null message, and breaks loop")
    @SuppressWarnings("unchecked")
    void asyncTransientExecutionExceptionBreaksLoopAndHandlesBlankNullMessages() throws Exception {
        OutboxEvent e1 = pendingEvent("ACC-1", "t", "TypeA", "{}");
        OutboxEvent e2 = pendingEvent("ACC-2", "t", "TypeA", "{}");

        CompletableFuture<SendResult<String, String>> failedFutureNullMsg = CompletableFuture.failedFuture(new RuntimeException((String) null));
        CompletableFuture<SendResult<String, String>> unawaitedFuture = mock(CompletableFuture.class);

        when(outboxEventRepository.findPendingForUpdateSkipLocked(BATCH_SIZE)).thenReturn(List.of(e1, e2));
        when(outboxKafkaTemplate.send(any(ProducerRecord.class)))
                .thenReturn(failedFutureNullMsg)
                .thenReturn(unawaitedFuture);

        outboxRelay.pollAndPublish();

        assertThat(e1.getStatus()).isEqualTo(OutboxStatus.PENDING);
        assertThat(e1.getRetryCount()).isEqualTo(1);
        assertThat(e1.getLastError()).isEqualTo("RuntimeException");

        assertThat(e2.getStatus()).isEqualTo(OutboxStatus.PENDING);
        assertThat(e2.getRetryCount()).isEqualTo(0);
        verify(unawaitedFuture, never()).get(anyLong(), any());
        verify(outboxEventRepository, times(1)).findPendingForUpdateSkipLocked(BATCH_SIZE);

        // Also test blank message fallback
        OutboxEvent e3 = pendingEvent("ACC-3", "t", "TypeA", "{}");
        CompletableFuture<SendResult<String, String>> failedFutureBlankMsg = CompletableFuture.failedFuture(new IllegalStateException("   "));
        when(outboxEventRepository.findPendingForUpdateSkipLocked(BATCH_SIZE)).thenReturn(List.of(e3));
        when(outboxKafkaTemplate.send(any(ProducerRecord.class))).thenReturn(failedFutureBlankMsg);

        outboxRelay.pollAndPublish();

        assertThat(e3.getStatus()).isEqualTo(OutboxStatus.PENDING);
        assertThat(e3.getRetryCount()).isEqualTo(1);
        assertThat(e3.getLastError()).isEqualTo("IllegalStateException");
    }

    @Test
    @DisplayName("Async non-retriable ExecutionException (nested RecordTooLargeException / InvalidTopicException) marks event 1 FAILED and event 2 SENT")
    @SuppressWarnings("unchecked")
    void asyncNonRetriableExecutionExceptionMarksFailedAndContinues() {
        OutboxEvent e1 = pendingEvent("ACC-1", "t", "TypeA", "{}");
        OutboxEvent e2 = pendingEvent("ACC-2", "t", "TypeA", "{}");

        RuntimeException nestedRecordTooLarge = new RuntimeException("outer", new RecordTooLargeException("too big"));
        when(outboxEventRepository.findPendingForUpdateSkipLocked(BATCH_SIZE))
                .thenReturn(List.of(e1, e2))
                .thenReturn(List.of());
        when(outboxKafkaTemplate.send(any(ProducerRecord.class)))
                .thenReturn(CompletableFuture.failedFuture(nestedRecordTooLarge))
                .thenReturn(CompletableFuture.completedFuture(mock(SendResult.class)));

        outboxRelay.pollAndPublish();

        assertThat(e1.getStatus()).isEqualTo(OutboxStatus.FAILED);
        assertThat(e1.getRetryCount()).isEqualTo(1);
        assertThat(e1.getLastError()).isEqualTo("outer");
        assertThat(e2.getStatus()).isEqualTo(OutboxStatus.SENT);
        assertThat(e2.getSentAt()).isNotNull();

        // Also verify InvalidTopicException
        OutboxEvent e3 = pendingEvent("ACC-3", "bad topic", "TypeA", "{}");
        OutboxEvent e4 = pendingEvent("ACC-4", "good.topic", "TypeA", "{}");

        when(outboxEventRepository.findPendingForUpdateSkipLocked(BATCH_SIZE))
                .thenReturn(List.of(e3, e4))
                .thenReturn(List.of());
        when(outboxKafkaTemplate.send(any(ProducerRecord.class)))
                .thenReturn(CompletableFuture.failedFuture(new InvalidTopicException("invalid topic")))
                .thenReturn(CompletableFuture.completedFuture(mock(SendResult.class)));

        outboxRelay.pollAndPublish();

        assertThat(e3.getStatus()).isEqualTo(OutboxStatus.FAILED);
        assertThat(e3.getRetryCount()).isEqualTo(1);
        assertThat(e3.getLastError()).isEqualTo("invalid topic");
        assertThat(e4.getStatus()).isEqualTo(OutboxStatus.SENT);
        assertThat(e4.getSentAt()).isNotNull();
    }

    @Test
    @DisplayName("Async TimeoutException keeps event PENDING and breaks await loop")
    @SuppressWarnings("unchecked")
    void asyncTimeoutExceptionKeepsPendingAndBreaksLoop() throws Exception {
        OutboxEvent e1 = pendingEvent("ACC-1", "t", "TypeA", "{}");
        OutboxEvent e2 = pendingEvent("ACC-2", "t", "TypeA", "{}");

        CompletableFuture<SendResult<String, String>> timedOutFuture = mock(CompletableFuture.class);
        CompletableFuture<SendResult<String, String>> secondFuture = mock(CompletableFuture.class);
        when(timedOutFuture.get(anyLong(), any(TimeUnit.class))).thenThrow(new TimeoutException("timed out"));

        when(outboxEventRepository.findPendingForUpdateSkipLocked(BATCH_SIZE)).thenReturn(List.of(e1, e2));
        when(outboxKafkaTemplate.send(any(ProducerRecord.class)))
                .thenReturn(timedOutFuture)
                .thenReturn(secondFuture);

        outboxRelay.pollAndPublish();

        assertThat(e1.getStatus()).isEqualTo(OutboxStatus.PENDING);
        assertThat(e1.getRetryCount()).isEqualTo(1);
        assertThat(e1.getLastError()).isEqualTo("timed out");

        assertThat(e2.getStatus()).isEqualTo(OutboxStatus.PENDING);
        assertThat(e2.getRetryCount()).isEqualTo(0);
        verify(secondFuture, never()).get(anyLong(), any());
        verify(outboxEventRepository, times(1)).findPendingForUpdateSkipLocked(BATCH_SIZE);
        verify(outboxEventRepository, times(1)).saveAll(List.of(e1, e2));
    }

    @Test
    @DisplayName("Async InterruptedException keeps event PENDING, restores interrupt flag, and breaks loop")
    @SuppressWarnings("unchecked")
    void asyncInterruptedExceptionKeepsPendingAndRestoresInterruptFlag() throws Exception {
        OutboxEvent e1 = pendingEvent("ACC-1", "t", "TypeA", "{}");
        OutboxEvent e2 = pendingEvent("ACC-2", "t", "TypeA", "{}");

        CompletableFuture<SendResult<String, String>> interruptedFuture = mock(CompletableFuture.class);
        CompletableFuture<SendResult<String, String>> secondFuture = mock(CompletableFuture.class);
        when(interruptedFuture.get(anyLong(), any(TimeUnit.class))).thenThrow(new InterruptedException("interrupted"));

        when(outboxEventRepository.findPendingForUpdateSkipLocked(BATCH_SIZE)).thenReturn(List.of(e1, e2));
        when(outboxKafkaTemplate.send(any(ProducerRecord.class)))
                .thenReturn(interruptedFuture)
                .thenReturn(secondFuture);

        try {
            outboxRelay.pollAndPublish();

            assertThat(Thread.currentThread().isInterrupted()).isTrue();
            assertThat(e1.getStatus()).isEqualTo(OutboxStatus.PENDING);
            assertThat(e1.getRetryCount()).isEqualTo(1);
            assertThat(e1.getLastError()).isEqualTo("Interrupted while awaiting Kafka ack");

            assertThat(e2.getStatus()).isEqualTo(OutboxStatus.PENDING);
            assertThat(e2.getRetryCount()).isEqualTo(0);
            verify(secondFuture, never()).get(anyLong(), any());
            verify(outboxEventRepository, times(1)).findPendingForUpdateSkipLocked(BATCH_SIZE);
            verify(outboxEventRepository, times(1)).saveAll(List.of(e1, e2));
        } finally {
            Thread.interrupted();
        }
    }

    @Test
    @DisplayName("ExecutionException with null cause falls back to ExecutionException itself")
    @SuppressWarnings("unchecked")
    void executionExceptionWithNullCauseHandledAsTransient() throws Exception {
        OutboxEvent e1 = pendingEvent("ACC-1", "t", "TypeA", "{}");
        CompletableFuture<SendResult<String, String>> future = mock(CompletableFuture.class);
        when(future.get(anyLong(), any(TimeUnit.class))).thenThrow(new ExecutionException("no cause", null));

        when(outboxEventRepository.findPendingForUpdateSkipLocked(BATCH_SIZE)).thenReturn(List.of(e1));
        when(outboxKafkaTemplate.send(any(ProducerRecord.class))).thenReturn(future);

        outboxRelay.pollAndPublish();

        assertThat(e1.getStatus()).isEqualTo(OutboxStatus.PENDING);
        assertThat(e1.getRetryCount()).isEqualTo(1);
        assertThat(e1.getLastError()).isEqualTo("no cause");
    }

    private void assertProducerRecordMatches(ProducerRecord<String, String> record, OutboxEvent event) {
        assertThat(record.topic()).isEqualTo(event.getTopic());
        assertThat(record.key()).isEqualTo(event.getPartitionKey());
        assertThat(record.value()).isEqualTo(event.getPayload());
        Header typeHeader = record.headers().lastHeader(AbstractJavaTypeMapper.DEFAULT_CLASSID_FIELD_NAME);
        assertThat(typeHeader).isNotNull();
        assertThat(new String(typeHeader.value(), StandardCharsets.UTF_8)).isEqualTo(event.getEventType());
    }
}
