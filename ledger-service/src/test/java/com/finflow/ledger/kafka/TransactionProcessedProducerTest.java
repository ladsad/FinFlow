package com.finflow.ledger.kafka;

import com.finflow.common.enums.TransactionStatus;
import com.finflow.common.enums.TransactionType;
import com.finflow.common.events.TransactionProcessedEvent;
import org.apache.kafka.clients.producer.RecordMetadata;
import org.apache.kafka.common.TopicPartition;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.ExtendWith;
import org.mockito.Mock;
import org.mockito.junit.jupiter.MockitoExtension;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.kafka.support.SendResult;

import java.math.BigDecimal;
import java.time.Instant;
import java.util.UUID;
import java.util.concurrent.CompletableFuture;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

@ExtendWith(MockitoExtension.class)
class TransactionProcessedProducerTest {

    @Mock
    private KafkaTemplate<String, Object> kafkaTemplate;

    private KafkaTransactionProcessedProducer producer;
    private final String topic = "transactions.processed";

    @BeforeEach
    void setUp() {
        producer = new KafkaTransactionProcessedProducer(kafkaTemplate, topic);
    }

    @Test
    @DisplayName("Should publish TransactionProcessedEvent with accountId as key")
    void shouldPublishProcessedEvent() {
        UUID id = UUID.randomUUID();
        String accountId = "ACC-PROC-1";
        TransactionProcessedEvent event = TransactionProcessedEvent.success(
                id, accountId, new BigDecimal("100.00"), "USD",
                TransactionType.DEBIT, Instant.now()
        );

        RecordMetadata metadata = new RecordMetadata(new TopicPartition(topic, 0), 0L, 0, 0L, 0, 0);
        SendResult<String, Object> sendResult = new SendResult<>(null, metadata);
        CompletableFuture<SendResult<String, Object>> future = CompletableFuture.completedFuture(sendResult);

        when(kafkaTemplate.send(eq(topic), eq(accountId), eq(event))).thenReturn(future);

        CompletableFuture<SendResult<String, Object>> result = producer.publishTransactionProcessed(event);

        assertThat(result).isNotNull();
        assertThat(result).isCompletedWithValue(sendResult);
        verify(kafkaTemplate).send(topic, accountId, event);
        assertThat(producer.getTopic()).isEqualTo(topic);
    }

    @Test
    @DisplayName("Should handle Kafka producer exceptional completion")
    void shouldHandleProducerFailure() {
        UUID id = UUID.randomUUID();
        String accountId = "ACC-PROC-1";
        TransactionProcessedEvent event = TransactionProcessedEvent.rejected(
                id, accountId, new BigDecimal("100.00"), "USD",
                TransactionType.DEBIT, "Invalid amount", Instant.now()
        );

        CompletableFuture<SendResult<String, Object>> failedFuture = new CompletableFuture<>();
        failedFuture.completeExceptionally(new RuntimeException("Broker disconnected"));

        when(kafkaTemplate.send(eq(topic), eq(accountId), eq(event))).thenReturn(failedFuture);

        CompletableFuture<SendResult<String, Object>> result = producer.publishTransactionProcessed(event);

        assertThat(result).isNotNull();
        assertThat(result).isCompletedExceptionally();
    }

    @Test
    @DisplayName("Should throw NullPointerException when publishing null event")
    void shouldThrowOnNullEvent() {
        assertThatThrownBy(() -> producer.publishTransactionProcessed(null))
                .isInstanceOf(NullPointerException.class);
    }
}
