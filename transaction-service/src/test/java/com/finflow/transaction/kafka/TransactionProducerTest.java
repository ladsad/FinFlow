package com.finflow.transaction.kafka;

import com.finflow.common.enums.TransactionStatus;
import com.finflow.common.enums.TransactionType;
import com.finflow.common.events.TransactionCreatedEvent;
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
class TransactionProducerTest {

    @Mock
    private KafkaTemplate<String, Object> kafkaTemplate;

    private KafkaTransactionProducer producer;
    private final String topic = "transactions.created";

    @BeforeEach
    void setUp() {
        producer = new KafkaTransactionProducer(kafkaTemplate, topic);
    }

    @Test
    @DisplayName("Should publish TransactionCreatedEvent with accountId as partition key")
    void shouldPublishEventWithAccountIdKey() {
        UUID id = UUID.randomUUID();
        String accountId = "ACC-999";
        TransactionCreatedEvent event = new TransactionCreatedEvent(
                id, accountId, new BigDecimal("100.00"), "USD",
                TransactionType.DEBIT, Instant.now(), TransactionStatus.PENDING
        );

        RecordMetadata metadata = new RecordMetadata(new TopicPartition(topic, 0), 0L, 0, 0L, 0, 0);
        SendResult<String, Object> sendResult = new SendResult<>(null, metadata);
        CompletableFuture<SendResult<String, Object>> future = CompletableFuture.completedFuture(sendResult);

        when(kafkaTemplate.send(eq(topic), eq(accountId), eq(event))).thenReturn(future);

        CompletableFuture<SendResult<String, Object>> result = producer.publishTransactionCreated(event);

        assertThat(result).isNotNull();
        assertThat(result).isCompletedWithValue(sendResult);
        verify(kafkaTemplate).send(topic, accountId, event);
        assertThat(producer.getTopic()).isEqualTo(topic);
    }

    @Test
    @DisplayName("Should handle Kafka producer failure future without throwing unchecked exception")
    void shouldHandleProducerFailure() {
        UUID id = UUID.randomUUID();
        String accountId = "ACC-999";
        TransactionCreatedEvent event = new TransactionCreatedEvent(
                id, accountId, new BigDecimal("100.00"), "USD",
                TransactionType.DEBIT, Instant.now(), TransactionStatus.PENDING
        );

        CompletableFuture<SendResult<String, Object>> failedFuture = new CompletableFuture<>();
        failedFuture.completeExceptionally(new RuntimeException("Kafka connection broker timeout"));

        when(kafkaTemplate.send(eq(topic), eq(accountId), eq(event))).thenReturn(failedFuture);

        CompletableFuture<SendResult<String, Object>> result = producer.publishTransactionCreated(event);

        assertThat(result).isNotNull();
        assertThat(result).isCompletedExceptionally();
    }

    @Test
    @DisplayName("Should throw NullPointerException when publishing null event")
    void shouldThrowOnNullEvent() {
        assertThatThrownBy(() -> producer.publishTransactionCreated(null))
                .isInstanceOf(NullPointerException.class);
    }
}
