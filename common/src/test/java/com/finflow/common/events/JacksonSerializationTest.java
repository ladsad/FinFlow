package com.finflow.common.events;

import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.databind.SerializationFeature;
import com.fasterxml.jackson.datatype.jsr310.JavaTimeModule;
import com.finflow.common.dto.ErrorResponse;
import com.finflow.common.dto.TransactionRequest;
import com.finflow.common.dto.TransactionResponse;
import com.finflow.common.enums.TransactionStatus;
import com.finflow.common.enums.TransactionType;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;

import java.math.BigDecimal;
import java.time.Instant;
import java.util.UUID;

import static org.assertj.core.api.Assertions.assertThat;

class JacksonSerializationTest {

    private static ObjectMapper objectMapper;

    @BeforeAll
    static void setUp() {
        objectMapper = new ObjectMapper();
        objectMapper.registerModule(new JavaTimeModule());
        objectMapper.disable(SerializationFeature.WRITE_DATES_AS_TIMESTAMPS);
    }

    @Test
    @DisplayName("Should serialize and deserialize TransactionCreatedEvent")
    void testTransactionCreatedEventRoundTrip() throws Exception {
        UUID id = UUID.randomUUID();
        Instant now = Instant.parse("2026-08-24T10:45:00Z");
        TransactionCreatedEvent event = new TransactionCreatedEvent(
                id, "ACC-12345", new BigDecimal("150.00"), "USD",
                TransactionType.DEBIT, now, TransactionStatus.PENDING
        );

        String json = objectMapper.writeValueAsString(event);
        assertThat(json).contains("\"status\":\"PENDING\"");
        assertThat(json).contains("\"type\":\"DEBIT\"");
        assertThat(json).contains("\"2026-08-24T10:45:00Z\"");

        TransactionCreatedEvent deserialized = objectMapper.readValue(json, TransactionCreatedEvent.class);
        assertThat(deserialized).isEqualTo(event);
    }

    @Test
    @DisplayName("Should serialize and deserialize TransactionProcessedEvent")
    void testTransactionProcessedEventRoundTrip() throws Exception {
        UUID id = UUID.randomUUID();
        Instant processedAt = Instant.parse("2026-08-24T10:45:00.123Z");
        TransactionProcessedEvent event = TransactionProcessedEvent.rejected(
                id, "ACC-12345", new BigDecimal("25000.00"), "USD",
                TransactionType.CREDIT, "Exceeds limit", processedAt
        );

        String json = objectMapper.writeValueAsString(event);
        assertThat(json).contains("\"status\":\"REJECTED\"");
        assertThat(json).contains("\"rejectionReason\":\"Exceeds limit\"");

        TransactionProcessedEvent deserialized = objectMapper.readValue(json, TransactionProcessedEvent.class);
        assertThat(deserialized).isEqualTo(event);
    }

    @Test
    @DisplayName("Should serialize and deserialize TransactionRequest")
    void testTransactionRequestRoundTrip() throws Exception {
        UUID id = UUID.randomUUID();
        Instant now = Instant.parse("2026-08-24T10:45:00Z");
        TransactionRequest req = TransactionRequest.builder()
                .id(id)
                .accountId("ACC-987")
                .amount(new BigDecimal("99.95"))
                .currency("USD")
                .type(TransactionType.DEBIT)
                .timestamp(now)
                .status(TransactionStatus.PENDING)
                .build();

        String json = objectMapper.writeValueAsString(req);
        TransactionRequest deserialized = objectMapper.readValue(json, TransactionRequest.class);
        assertThat(deserialized).isEqualTo(req);
    }

    @Test
    @DisplayName("Should serialize and deserialize TransactionResponse")
    void testTransactionResponseRoundTrip() throws Exception {
        UUID id = UUID.randomUUID();
        Instant now = Instant.parse("2026-08-24T10:45:00Z");
        Instant processed = Instant.parse("2026-08-24T10:45:00.050Z");
        TransactionResponse resp = TransactionResponse.builder()
                .id(id)
                .accountId("ACC-987")
                .amount(new BigDecimal("99.95"))
                .currency("USD")
                .type(TransactionType.DEBIT)
                .status(TransactionStatus.PROCESSED)
                .timestamp(now)
                .processedAt(processed)
                .build();

        String json = objectMapper.writeValueAsString(resp);
        TransactionResponse deserialized = objectMapper.readValue(json, TransactionResponse.class);
        assertThat(deserialized).isEqualTo(resp);
    }

    @Test
    @DisplayName("Should serialize and deserialize ErrorResponse")
    void testErrorResponseRoundTrip() throws Exception {
        ErrorResponse error = ErrorResponse.badRequest(
                "Invalid parameters", "/transactions",
                java.util.List.of(new ErrorResponse.ValidationError("amount", "-10", "Must be positive"))
        );

        String json = objectMapper.writeValueAsString(error);
        assertThat(json).contains("\"status\":400");
        assertThat(json).contains("\"title\":\"Bad Request\"");
        assertThat(json).contains("\"field\":\"amount\"");

        ErrorResponse deserialized = objectMapper.readValue(json, ErrorResponse.class);
        assertThat(deserialized.getStatus()).isEqualTo(400);
        assertThat(deserialized.getTitle()).isEqualTo("Bad Request");
        assertThat(deserialized.getErrors()).hasSize(1);
    }
}
