package com.finflow.common;

import com.fasterxml.jackson.core.JsonProcessingException;
import com.fasterxml.jackson.databind.DeserializationFeature;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.databind.SerializationFeature;
import com.fasterxml.jackson.datatype.jsr310.JavaTimeModule;
import com.finflow.common.dto.ErrorResponse;
import com.finflow.common.dto.TransactionRequest;
import com.finflow.common.dto.TransactionResponse;
import com.finflow.common.enums.RejectionReason;
import com.finflow.common.enums.TransactionStatus;
import com.finflow.common.enums.TransactionType;
import com.finflow.common.events.TransactionCreatedEvent;
import com.finflow.common.events.TransactionProcessedEvent;
import jakarta.validation.ConstraintViolation;
import jakarta.validation.Validation;
import jakarta.validation.Validator;
import jakarta.validation.ValidatorFactory;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Nested;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;

import java.math.BigDecimal;
import java.time.Instant;
import java.util.ArrayList;
import java.util.Collections;
import java.util.List;
import java.util.Optional;
import java.util.Set;
import java.util.UUID;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

class AdversarialStressTest {

    private static Validator validator;
    private static ObjectMapper objectMapper;

    @BeforeAll
    static void setUp() {
        ValidatorFactory factory = Validation.buildDefaultValidatorFactory();
        validator = factory.getValidator();

        objectMapper = new ObjectMapper();
        objectMapper.registerModule(new JavaTimeModule());
        objectMapper.disable(SerializationFeature.WRITE_DATES_AS_TIMESTAMPS);
    }

    @Nested
    @DisplayName("Adversarial Bean Validation Tests for TransactionRequest")
    class ValidationAdversarialTests {

        @Test
        @DisplayName("Should accept exactly 1-character and 64-character accountId (boundaries)")
        void testAccountIdBoundaries() {
            TransactionRequest req1 = validRequestBuilder().accountId("A").build();
            Set<ConstraintViolation<TransactionRequest>> v1 = validator.validate(req1);
            assertThat(v1).isEmpty();

            String max64 = "A".repeat(64);
            TransactionRequest req64 = validRequestBuilder().accountId(max64).build();
            Set<ConstraintViolation<TransactionRequest>> v64 = validator.validate(req64);
            assertThat(v64).isEmpty();
        }

        @Test
        @DisplayName("Should reject 65-character accountId and empty accountId")
        void testAccountIdViolations() {
            String len65 = "A".repeat(65);
            TransactionRequest req65 = validRequestBuilder().accountId(len65).build();
            Set<ConstraintViolation<TransactionRequest>> v65 = validator.validate(req65);
            assertThat(v65).hasSize(1);
            assertThat(v65.iterator().next().getPropertyPath().toString()).isEqualTo("accountId");

            TransactionRequest reqBlank = validRequestBuilder().accountId("   ").build();
            Set<ConstraintViolation<TransactionRequest>> vBlank = validator.validate(reqBlank);
            assertThat(vBlank).isNotEmpty();

            TransactionRequest reqEmpty = validRequestBuilder().accountId("").build();
            Set<ConstraintViolation<TransactionRequest>> vEmpty = validator.validate(reqEmpty);
            assertThat(vEmpty).isNotEmpty();

            TransactionRequest reqNull = validRequestBuilder().accountId(null).build();
            Set<ConstraintViolation<TransactionRequest>> vNull = validator.validate(reqNull);
            assertThat(vNull).isNotEmpty();
        }

        @ParameterizedTest
        @ValueSource(strings = {"USD", "EUR", "GBP", "JPY", "CHF", "CAD", "AUD", "CNY", "INR"})
        @DisplayName("Should accept valid ISO-4217 3-letter uppercase currency codes")
        void testValidCurrencies(String currency) {
            TransactionRequest req = validRequestBuilder().currency(currency).build();
            assertThat(validator.validate(req)).isEmpty();
        }

        @ParameterizedTest
        @ValueSource(strings = {"usd", "eur", "US", "USDT", "123", "$$$", "U D", "US\n", "US1", ""})
        @DisplayName("Should reject invalid currency formats")
        void testInvalidCurrencies(String invalidCurrency) {
            TransactionRequest req = validRequestBuilder().currency(invalidCurrency).build();
            Set<ConstraintViolation<TransactionRequest>> violations = validator.validate(req);
            assertThat(violations).anyMatch(v -> v.getPropertyPath().toString().equals("currency"));
        }

        @Test
        @DisplayName("Should reject all null mandatory fields in TransactionRequest")
        void testAllNullFields() {
            TransactionRequest emptyReq = new TransactionRequest();
            Set<ConstraintViolation<TransactionRequest>> violations = validator.validate(emptyReq);
            assertThat(violations).hasSize(7);
        }
    }

    @Nested
    @DisplayName("Adversarial Event Records Immutability & Null Invariant Tests")
    class EventRecordsInvariantTests {

        @Test
        @DisplayName("TransactionCreatedEvent must strictly reject null for all 7 arguments")
        void testTransactionCreatedEventNullRejections() {
            UUID id = UUID.randomUUID();
            Instant now = Instant.now();
            BigDecimal amount = new BigDecimal("100.00");
            String accountId = "ACC-001";
            String currency = "USD";
            TransactionType type = TransactionType.DEBIT;
            TransactionStatus status = TransactionStatus.PENDING;

            assertThatThrownBy(() -> new TransactionCreatedEvent(null, accountId, amount, currency, type, now, status))
                    .isInstanceOf(NullPointerException.class).hasMessageContaining("id");
            assertThatThrownBy(() -> new TransactionCreatedEvent(id, null, amount, currency, type, now, status))
                    .isInstanceOf(NullPointerException.class).hasMessageContaining("accountId");
            assertThatThrownBy(() -> new TransactionCreatedEvent(id, accountId, null, currency, type, now, status))
                    .isInstanceOf(NullPointerException.class).hasMessageContaining("amount");
            assertThatThrownBy(() -> new TransactionCreatedEvent(id, accountId, amount, null, type, now, status))
                    .isInstanceOf(NullPointerException.class).hasMessageContaining("currency");
            assertThatThrownBy(() -> new TransactionCreatedEvent(id, accountId, amount, currency, null, now, status))
                    .isInstanceOf(NullPointerException.class).hasMessageContaining("type");
            assertThatThrownBy(() -> new TransactionCreatedEvent(id, accountId, amount, currency, type, null, status))
                    .isInstanceOf(NullPointerException.class).hasMessageContaining("timestamp");
            assertThatThrownBy(() -> new TransactionCreatedEvent(id, accountId, amount, currency, type, now, null))
                    .isInstanceOf(NullPointerException.class).hasMessageContaining("status");
        }

        @Test
        @DisplayName("TransactionProcessedEvent must strictly reject null for non-nullable fields")
        void testTransactionProcessedEventNullRejections() {
            UUID id = UUID.randomUUID();
            Instant now = Instant.now();
            BigDecimal amount = new BigDecimal("100.00");
            String accountId = "ACC-001";
            String currency = "USD";
            TransactionType type = TransactionType.DEBIT;
            TransactionStatus status = TransactionStatus.PROCESSED;

            assertThatThrownBy(() -> new TransactionProcessedEvent(null, accountId, amount, currency, type, status, null, now))
                    .isInstanceOf(NullPointerException.class).hasMessageContaining("id");
            assertThatThrownBy(() -> new TransactionProcessedEvent(id, null, amount, currency, type, status, null, now))
                    .isInstanceOf(NullPointerException.class).hasMessageContaining("accountId");
            assertThatThrownBy(() -> new TransactionProcessedEvent(id, accountId, null, currency, type, status, null, now))
                    .isInstanceOf(NullPointerException.class).hasMessageContaining("amount");
            assertThatThrownBy(() -> new TransactionProcessedEvent(id, accountId, amount, null, type, status, null, now))
                    .isInstanceOf(NullPointerException.class).hasMessageContaining("currency");
            assertThatThrownBy(() -> new TransactionProcessedEvent(id, accountId, amount, currency, null, status, null, now))
                    .isInstanceOf(NullPointerException.class).hasMessageContaining("type");
            assertThatThrownBy(() -> new TransactionProcessedEvent(id, accountId, amount, currency, type, null, null, now))
                    .isInstanceOf(NullPointerException.class).hasMessageContaining("status");
            assertThatThrownBy(() -> new TransactionProcessedEvent(id, accountId, amount, currency, type, status, null, null))
                    .isInstanceOf(NullPointerException.class).hasMessageContaining("processedAt");
        }

        @Test
        @DisplayName("TransactionProcessedEvent allows null rejectionReason when PROCESSED")
        void testRejectionReasonNullableWhenProcessed() {
            UUID id = UUID.randomUUID();
            Instant now = Instant.now();
            TransactionProcessedEvent event = TransactionProcessedEvent.success(
                    id, "ACC-001", new BigDecimal("50.00"), "USD", TransactionType.DEBIT, now
            );
            assertThat(event.rejectionReason()).isNull();
            assertThat(event.status()).isEqualTo(TransactionStatus.PROCESSED);
        }

        @Test
        @DisplayName("TransactionProcessedEvent handles non-null rejectionReason when REJECTED")
        void testRejectionReasonWhenRejected() {
            UUID id = UUID.randomUUID();
            Instant now = Instant.now();
            TransactionProcessedEvent event = TransactionProcessedEvent.rejected(
                    id, "ACC-001", new BigDecimal("50.00"), "USD", TransactionType.DEBIT,
                    RejectionReason.RATE_LIMIT_EXCEEDED.getDescription(), now
            );
            assertThat(event.rejectionReason()).isEqualTo(RejectionReason.RATE_LIMIT_EXCEEDED.getDescription());
            assertThat(event.status()).isEqualTo(TransactionStatus.REJECTED);
        }
    }

    @Nested
    @DisplayName("Adversarial JSON Serialization & Deserialization Anomalies")
    class JacksonAnomaliesTests {

        @Test
        @DisplayName("Extreme BigDecimal scales and large values serialization round-trip")
        void testExtremeBigDecimalRoundTrip() throws Exception {
            List<BigDecimal> amounts = List.of(
                    BigDecimal.ZERO,
                    new BigDecimal("0.0000000001"),
                    new BigDecimal("-100.50"),
                    new BigDecimal("10000.00"),
                    new BigDecimal("999999999999999999999999999999.9999")
            );

            for (BigDecimal amount : amounts) {
                TransactionCreatedEvent event = new TransactionCreatedEvent(
                        UUID.randomUUID(), "ACC-SCALE", amount, "USD",
                        TransactionType.CREDIT, Instant.now(), TransactionStatus.PENDING
                );

                String json = objectMapper.writeValueAsString(event);
                TransactionCreatedEvent deserialized = objectMapper.readValue(json, TransactionCreatedEvent.class);
                assertThat(deserialized.amount()).isEqualByComparingTo(amount);
            }
        }

        @Test
        @DisplayName("Timestamp formatting compatibility with ISO-8601 offsets and fractional seconds")
        void testTimestampFormats() throws Exception {
            String jsonWithOffset = """
                    {
                      "id": "550e8400-e29b-41d4-a716-446655440000",
                      "accountId": "ACC-TIME",
                      "amount": 100.00,
                      "currency": "USD",
                      "type": "DEBIT",
                      "timestamp": "2026-08-24T10:45:00+00:00",
                      "status": "PENDING"
                    }
                    """;

            TransactionCreatedEvent event = objectMapper.readValue(jsonWithOffset, TransactionCreatedEvent.class);
            assertThat(event.timestamp()).isEqualTo(Instant.parse("2026-08-24T10:45:00Z"));

            String jsonWithNanos = """
                    {
                      "id": "550e8400-e29b-41d4-a716-446655440000",
                      "accountId": "ACC-TIME",
                      "amount": 100.00,
                      "currency": "USD",
                      "type": "DEBIT",
                      "timestamp": "2026-08-24T10:45:00.123456789Z",
                      "status": "PENDING"
                    }
                    """;
            TransactionCreatedEvent eventNanos = objectMapper.readValue(jsonWithNanos, TransactionCreatedEvent.class);
            assertThat(eventNanos.timestamp()).isEqualTo(Instant.parse("2026-08-24T10:45:00.123456789Z"));
        }

        @Test
        @DisplayName("JsonInclude.NON_NULL in TransactionResponse omits null fields")
        void testResponseNullFieldsOmitted() throws Exception {
            TransactionResponse resp = TransactionResponse.builder()
                    .id(UUID.randomUUID())
                    .accountId("ACC-NULL")
                    .amount(new BigDecimal("10.00"))
                    .currency("USD")
                    .type(TransactionType.DEBIT)
                    .status(TransactionStatus.PENDING)
                    .timestamp(Instant.now())
                    .rejectionReason(null)
                    .processedAt(null)
                    .build();

            String json = objectMapper.writeValueAsString(resp);
            assertThat(json).doesNotContain("rejectionReason");
            assertThat(json).doesNotContain("processedAt");
        }

        @Test
        @DisplayName("ErrorResponse immutability: getErrors() returns unmodifiable list")
        void testErrorResponseUnmodifiableList() {
            ErrorResponse response = ErrorResponse.badRequest(
                    "Invalid payload", "/transactions",
                    List.of(new ErrorResponse.ValidationError("currency", "US", "Must be 3 letters"))
            );

            List<ErrorResponse.ValidationError> errors = response.getErrors();
            assertThatThrownBy(() -> errors.add(new ErrorResponse.ValidationError("other", "x", "msg")))
                    .isInstanceOf(UnsupportedOperationException.class);
        }
    }

    @Nested
    @DisplayName("Adversarial RejectionReason & Status Enum Tests")
    class EnumAdversarialTests {

        @Test
        @DisplayName("RejectionReason fromDescription should match case-insensitively with untrimmed input")
        void testRejectionReasonFromDescription() {
            for (RejectionReason reason : RejectionReason.values()) {
                String desc = reason.getDescription();
                Optional<RejectionReason> matchedLower = RejectionReason.fromDescription("  \n" + desc.toLowerCase() + "\t  ");
                assertThat(matchedLower).contains(reason);

                Optional<RejectionReason> matchedUpper = RejectionReason.fromDescription(desc.toUpperCase());
                assertThat(matchedUpper).contains(reason);
            }
        }

        @Test
        @DisplayName("RejectionReason fromDescription should not match partial substrings or prefixes")
        void testRejectionReasonNoPartialMatch() {
            assertThat(RejectionReason.fromDescription("Amount must be strictly")).isEmpty();
            assertThat(RejectionReason.fromDescription("Rate limit exceeded")).isEmpty();
            assertThat(RejectionReason.fromDescription("Amount exceeds maximum")).isEmpty();
        }

        @Test
        @DisplayName("TransactionStatus terminal state correctness")
        void testTransactionStatusTerminal() {
            assertThat(TransactionStatus.PENDING.isTerminal()).isFalse();
            assertThat(TransactionStatus.PROCESSED.isTerminal()).isTrue();
            assertThat(TransactionStatus.REJECTED.isTerminal()).isTrue();
        }
    }

    @Nested
    @DisplayName("Adversarial Concurrency Stress Tests")
    class ConcurrencyStressTests {

        @Test
        @DisplayName("Concurrent serialization and deserialization round-trip across 10 threads")
        void testConcurrentSerialization() throws InterruptedException {
            int threadCount = 10;
            int iterationsPerThread = 100;
            ExecutorService executor = Executors.newFixedThreadPool(threadCount);
            CountDownLatch latch = new CountDownLatch(threadCount);
            AtomicInteger errorCount = new AtomicInteger(0);

            for (int t = 0; t < threadCount; t++) {
                final int threadId = t;
                executor.submit(() -> {
                    try {
                        for (int i = 0; i < iterationsPerThread; i++) {
                            UUID id = UUID.randomUUID();
                            Instant now = Instant.now();
                            TransactionCreatedEvent event = new TransactionCreatedEvent(
                                    id, "ACC-TH-" + threadId, new BigDecimal("123.45"), "USD",
                                    TransactionType.DEBIT, now, TransactionStatus.PENDING
                            );

                            String json = objectMapper.writeValueAsString(event);
                            TransactionCreatedEvent roundTrip = objectMapper.readValue(json, TransactionCreatedEvent.class);
                            if (!roundTrip.equals(event)) {
                                errorCount.incrementAndGet();
                            }
                        }
                    } catch (Exception e) {
                        errorCount.incrementAndGet();
                    } finally {
                        latch.countDown();
                    }
                });
            }

            boolean finished = latch.await(10, TimeUnit.SECONDS);
            executor.shutdown();
            assertThat(finished).isTrue();
            assertThat(errorCount.get()).isEqualTo(0);
        }
    }

    private static TransactionRequest.Builder validRequestBuilder() {
        return TransactionRequest.builder()
                .id(UUID.randomUUID())
                .accountId("ACC-VALID-001")
                .amount(new BigDecimal("100.00"))
                .currency("USD")
                .type(TransactionType.DEBIT)
                .timestamp(Instant.now())
                .status(TransactionStatus.PENDING);
    }
}
