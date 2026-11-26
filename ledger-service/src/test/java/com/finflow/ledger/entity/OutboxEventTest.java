package com.finflow.ledger.entity;

import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;

import java.time.Instant;
import java.util.UUID;

import static org.assertj.core.api.Assertions.assertThat;

class OutboxEventTest {

    @Test
    @DisplayName("Should test full builder, getters, setters, equals, hashCode and toString of OutboxEvent")
    void testOutboxEventModel() {
        UUID id = UUID.randomUUID();
        UUID aggregateId = UUID.randomUUID();
        Instant createdAt = Instant.parse("2026-08-24T10:00:00Z");
        Instant sentAt = Instant.parse("2026-08-24T10:00:05Z");

        OutboxEvent event = OutboxEvent.builder()
                .id(id)
                .aggregateId(aggregateId)
                .partitionKey("ACC-100")
                .topic("transaction.processed")
                .eventType("TransactionProcessedEvent")
                .payload("{\"status\":\"PROCESSED\"}")
                .status(OutboxStatus.PENDING)
                .retryCount(1)
                .lastError("transient")
                .createdAt(createdAt)
                .sentAt(sentAt)
                .build();

        assertThat(event.getId()).isEqualTo(id);
        assertThat(event.getAggregateId()).isEqualTo(aggregateId);
        assertThat(event.getPartitionKey()).isEqualTo("ACC-100");
        assertThat(event.getTopic()).isEqualTo("transaction.processed");
        assertThat(event.getEventType()).isEqualTo("TransactionProcessedEvent");
        assertThat(event.getPayload()).isEqualTo("{\"status\":\"PROCESSED\"}");
        assertThat(event.getStatus()).isEqualTo(OutboxStatus.PENDING);
        assertThat(event.getRetryCount()).isEqualTo(1);
        assertThat(event.getLastError()).isEqualTo("transient");
        assertThat(event.getCreatedAt()).isEqualTo(createdAt);
        assertThat(event.getSentAt()).isEqualTo(sentAt);

        // Mutators
        UUID newAggregateId = UUID.randomUUID();
        Instant newCreatedAt = createdAt.plusSeconds(10);
        Instant newSentAt = sentAt.plusSeconds(10);

        event.setAggregateId(newAggregateId);
        event.setPartitionKey("ACC-200");
        event.setTopic("transaction.rejected");
        event.setEventType("TransactionRejectedEvent");
        event.setPayload("{\"status\":\"REJECTED\"}");
        event.setStatus(OutboxStatus.SENT);
        event.setRetryCount(3);
        event.setLastError("broker timeout");
        event.setCreatedAt(newCreatedAt);
        event.setSentAt(newSentAt);

        assertThat(event.getAggregateId()).isEqualTo(newAggregateId);
        assertThat(event.getPartitionKey()).isEqualTo("ACC-200");
        assertThat(event.getTopic()).isEqualTo("transaction.rejected");
        assertThat(event.getEventType()).isEqualTo("TransactionRejectedEvent");
        assertThat(event.getPayload()).isEqualTo("{\"status\":\"REJECTED\"}");
        assertThat(event.getStatus()).isEqualTo(OutboxStatus.SENT);
        assertThat(event.getRetryCount()).isEqualTo(3);
        assertThat(event.getLastError()).isEqualTo("broker timeout");
        assertThat(event.getCreatedAt()).isEqualTo(newCreatedAt);
        assertThat(event.getSentAt()).isEqualTo(newSentAt);

        // Equals & HashCode
        assertThat(event).isEqualTo(event);

        OutboxEvent sameIdEvent = new OutboxEvent();
        sameIdEvent.setId(id);
        assertThat(event).isEqualTo(sameIdEvent);
        assertThat(event.hashCode()).isEqualTo(sameIdEvent.hashCode());

        OutboxEvent diffIdEvent = new OutboxEvent();
        diffIdEvent.setId(UUID.randomUUID());
        assertThat(event).isNotEqualTo(diffIdEvent);
        assertThat(event).isNotEqualTo(null);
        assertThat(event).isNotEqualTo(new Object());

        // ToString
        assertThat(event.toString())
                .contains(id.toString())
                .contains(newAggregateId.toString())
                .contains("ACC-200")
                .contains("transaction.rejected")
                .contains("TransactionRejectedEvent")
                .contains("SENT")
                .contains("retryCount=3");
    }

    @Test
    @DisplayName("Persistable.isNew() returns true before markNotNew() and false after")
    void testIsNewLifecycle() {
        OutboxEvent event = OutboxEvent.builder()
                .id(UUID.randomUUID())
                .status(OutboxStatus.PENDING)
                .build();

        assertThat(event.isNew()).isTrue();

        event.markNotNew();

        assertThat(event.isNew()).isFalse();
    }

    @Test
    @DisplayName("markSent sets SENT status, sentAt timestamp, and clears lastError")
    void testMarkSent() {
        OutboxEvent event = OutboxEvent.builder()
                .id(UUID.randomUUID())
                .status(OutboxStatus.PENDING)
                .retryCount(2)
                .lastError("previous failure")
                .build();

        Instant sentAt = Instant.parse("2026-08-24T12:34:56Z");
        event.markSent(sentAt);

        assertThat(event.getStatus()).isEqualTo(OutboxStatus.SENT);
        assertThat(event.getSentAt()).isEqualTo(sentAt);
        assertThat(event.getLastError()).isNull();
        assertThat(event.getRetryCount()).isEqualTo(2);
    }

    @Test
    @DisplayName("recordTransientFailure keeps PENDING, increments retryCount, truncates > 500 chars, and handles null")
    void testRecordTransientFailure() {
        OutboxEvent event = OutboxEvent.builder()
                .id(UUID.randomUUID())
                .status(OutboxStatus.PENDING)
                .retryCount(0)
                .build();

        event.recordTransientFailure("short error");
        assertThat(event.getStatus()).isEqualTo(OutboxStatus.PENDING);
        assertThat(event.getRetryCount()).isEqualTo(1);
        assertThat(event.getLastError()).isEqualTo("short error");

        String exact500 = "a".repeat(500);
        event.recordTransientFailure(exact500);
        assertThat(event.getStatus()).isEqualTo(OutboxStatus.PENDING);
        assertThat(event.getRetryCount()).isEqualTo(2);
        assertThat(event.getLastError()).hasSize(500).isEqualTo(exact500);

        String over500 = "b".repeat(500) + "extra-chars";
        event.recordTransientFailure(over500);
        assertThat(event.getStatus()).isEqualTo(OutboxStatus.PENDING);
        assertThat(event.getRetryCount()).isEqualTo(3);
        assertThat(event.getLastError()).hasSize(500).isEqualTo("b".repeat(500));

        event.recordTransientFailure(null);
        assertThat(event.getStatus()).isEqualTo(OutboxStatus.PENDING);
        assertThat(event.getRetryCount()).isEqualTo(4);
        assertThat(event.getLastError()).isNull();
    }

    @Test
    @DisplayName("markFailed sets FAILED status, increments retryCount, and truncates lastError")
    void testMarkFailed() {
        OutboxEvent event = OutboxEvent.builder()
                .id(UUID.randomUUID())
                .status(OutboxStatus.PENDING)
                .retryCount(4)
                .build();

        String over500 = "x".repeat(500) + "overflow";
        event.markFailed(over500);

        assertThat(event.getStatus()).isEqualTo(OutboxStatus.FAILED);
        assertThat(event.getRetryCount()).isEqualTo(5);
        assertThat(event.getLastError()).hasSize(500).isEqualTo("x".repeat(500));

        OutboxEvent nullErrorEvent = OutboxEvent.builder()
                .id(UUID.randomUUID())
                .status(OutboxStatus.PENDING)
                .retryCount(0)
                .lastError("old error")
                .build();

        nullErrorEvent.markFailed(null);

        assertThat(nullErrorEvent.getStatus()).isEqualTo(OutboxStatus.FAILED);
        assertThat(nullErrorEvent.getRetryCount()).isEqualTo(1);
        assertThat(nullErrorEvent.getLastError()).isNull();
    }
}
