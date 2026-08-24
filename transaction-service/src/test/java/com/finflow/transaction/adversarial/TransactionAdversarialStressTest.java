package com.finflow.transaction.adversarial;

import com.fasterxml.jackson.databind.ObjectMapper;
import com.finflow.common.dto.TransactionRequest;
import com.finflow.common.dto.TransactionResponse;
import com.finflow.common.enums.TransactionStatus;
import com.finflow.common.enums.TransactionType;
import com.finflow.common.events.TransactionCreatedEvent;
import com.finflow.common.events.TransactionProcessedEvent;
import com.finflow.transaction.config.CorrelationIdFilter;
import com.finflow.transaction.controller.TransactionController;
import com.finflow.transaction.exception.DuplicateTransactionException;
import com.finflow.transaction.exception.GlobalExceptionHandler;
import com.finflow.transaction.exception.TransactionNotFoundException;
import com.finflow.transaction.kafka.TransactionProducer;
import com.finflow.transaction.repository.InMemoryTransactionRepository;
import com.finflow.transaction.repository.TransactionRecord;
import com.finflow.transaction.service.TransactionService;
import com.finflow.transaction.service.TransactionServiceImpl;
import io.micrometer.tracing.Span;
import io.micrometer.tracing.Tracer;
import jakarta.servlet.FilterChain;
import jakarta.servlet.ServletException;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Nested;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;
import org.junit.jupiter.params.provider.ValueSource;
import org.mockito.Mockito;
import org.slf4j.MDC;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.autoconfigure.web.servlet.WebMvcTest;
import org.springframework.boot.test.mock.mockito.MockBean;
import org.springframework.context.annotation.Import;
import org.springframework.http.MediaType;
import org.springframework.mock.web.MockHttpServletRequest;
import org.springframework.mock.web.MockHttpServletResponse;
import org.springframework.test.web.servlet.MockMvc;

import java.io.IOException;
import java.math.BigDecimal;
import java.time.Instant;
import java.util.ArrayList;
import java.util.Collections;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Set;
import java.util.UUID;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.ConcurrentLinkedQueue;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicReference;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.hamcrest.Matchers.containsString;
import static org.hamcrest.Matchers.is;
import static org.hamcrest.Matchers.notNullValue;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.times;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;
import static org.springframework.test.web.servlet.request.MockMvcRequestBuilders.get;
import static org.springframework.test.web.servlet.request.MockMvcRequestBuilders.post;
import static org.springframework.test.web.servlet.result.MockMvcResultMatchers.header;
import static org.springframework.test.web.servlet.result.MockMvcResultMatchers.jsonPath;
import static org.springframework.test.web.servlet.result.MockMvcResultMatchers.status;

@DisplayName("Adversarial Stress & Boundary Challenge Suite - Transaction Service")
public class TransactionAdversarialStressTest {

    // =========================================================================
    // 1. REST Payload Validation & Edge Case WebMvc Tests
    // =========================================================================
    @Nested
    @DisplayName("1. REST Payload Validation Edge Cases & Anomaly Injection")
    @WebMvcTest(controllers = TransactionController.class)
    @Import({GlobalExceptionHandler.class, CorrelationIdFilter.class})
    class RestPayloadAdversarialWebMvcTests {

        @Autowired
        private MockMvc mockMvc;

        @Autowired
        private ObjectMapper objectMapper;

        @MockBean
        private TransactionService mockTransactionService;

        @ParameterizedTest(name = "Malformed UUID payload: [{0}]")
        @ValueSource(strings = {
                "\"not-a-uuid\"",
                "\"12345\"",
                "\"\"",
                "\"   \"",
                "\"550e8400-e29b-41d4-a716-44665544000Z\"",
                "\"550e8400-e29b-41d4-a716-44665544000\"",
                "\"550e8400-e29b-41d4-a716-4466554400000\"",
                "123456789",
                "true",
                "[]"
        })
        @DisplayName("Challenge: Rejection of malformed / invalid UUID representations in payload")
        void shouldRejectMalformedUuidInRequestBody(String malformedUuidJson) throws Exception {
            String jsonPayload = """
                    {
                        "id": %s,
                        "accountId": "ACC-VALID-1",
                        "amount": 100.00,
                        "currency": "USD",
                        "type": "DEBIT",
                        "timestamp": "2026-08-24T12:00:00Z",
                        "status": "PENDING"
                    }
                    """.formatted(malformedUuidJson);

            mockMvc.perform(post("/transactions")
                            .contentType(MediaType.APPLICATION_JSON)
                            .content(jsonPayload))
                    .andExpect(status().isBadRequest())
                    .andExpect(jsonPath("$.status", is(400)))
                    .andExpect(jsonPath("$.title", is("Bad Request")));

            verify(mockTransactionService, never()).ingestTransaction(any());
        }

        @Test
        @DisplayName("Challenge: Rejection when UUID field is null or missing")
        void shouldRejectNullOrMissingUuidField() throws Exception {
            String nullUuidJson = """
                    {
                        "id": null,
                        "accountId": "ACC-VALID-1",
                        "amount": 100.00,
                        "currency": "USD",
                        "type": "DEBIT",
                        "timestamp": "2026-08-24T12:00:00Z",
                        "status": "PENDING"
                    }
                    """;

            mockMvc.perform(post("/transactions")
                            .contentType(MediaType.APPLICATION_JSON)
                            .content(nullUuidJson))
                    .andExpect(status().isBadRequest())
                    .andExpect(jsonPath("$.status", is(400)))
                    .andExpect(jsonPath("$.errors", notNullValue()));

            String missingUuidJson = """
                    {
                        "accountId": "ACC-VALID-1",
                        "amount": 100.00,
                        "currency": "USD",
                        "type": "DEBIT",
                        "timestamp": "2026-08-24T12:00:00Z",
                        "status": "PENDING"
                    }
                    """;

            mockMvc.perform(post("/transactions")
                            .contentType(MediaType.APPLICATION_JSON)
                            .content(missingUuidJson))
                    .andExpect(status().isBadRequest())
                    .andExpect(jsonPath("$.status", is(400)))
                    .andExpect(jsonPath("$.errors", notNullValue()));

            verify(mockTransactionService, never()).ingestTransaction(any());
        }

        @ParameterizedTest(name = "Invalid accountId: [{0}]")
        @ValueSource(strings = {
                "",
                " ",
                "   ",
                "\t\n"
        })
        @DisplayName("Challenge: Rejection of blank / whitespace-only accountId")
        void shouldRejectBlankAccountId(String blankAccount) throws Exception {
            TransactionRequest req = TransactionRequest.builder()
                    .id(UUID.randomUUID())
                    .accountId(blankAccount)
                    .amount(new BigDecimal("100.00"))
                    .currency("USD")
                    .type(TransactionType.DEBIT)
                    .status(TransactionStatus.PENDING)
                    .timestamp(Instant.now())
                    .build();

            mockMvc.perform(post("/transactions")
                            .contentType(MediaType.APPLICATION_JSON)
                            .content(objectMapper.writeValueAsString(req)))
                    .andExpect(status().isBadRequest())
                    .andExpect(jsonPath("$.status", is(400)))
                    .andExpect(jsonPath("$.errors", notNullValue()));

            verify(mockTransactionService, never()).ingestTransaction(any());
        }

        @Test
        @DisplayName("Challenge: Rejection when accountId exceeds max length of 64 chars")
        void shouldRejectAccountIdExceeding64Chars() throws Exception {
            String len65 = "A".repeat(65);
            TransactionRequest req = TransactionRequest.builder()
                    .id(UUID.randomUUID())
                    .accountId(len65)
                    .amount(new BigDecimal("100.00"))
                    .currency("USD")
                    .type(TransactionType.DEBIT)
                    .status(TransactionStatus.PENDING)
                    .timestamp(Instant.now())
                    .build();

            mockMvc.perform(post("/transactions")
                            .contentType(MediaType.APPLICATION_JSON)
                            .content(objectMapper.writeValueAsString(req)))
                    .andExpect(status().isBadRequest())
                    .andExpect(jsonPath("$.status", is(400)))
                    .andExpect(jsonPath("$.errors", notNullValue()));

            verify(mockTransactionService, never()).ingestTransaction(any());
        }

        @Test
        @DisplayName("Challenge: Acceptance of boundary accountId lengths 1 and 64")
        void shouldAcceptBoundaryAccountIdLengths() throws Exception {
            UUID id1 = UUID.randomUUID();
            TransactionResponse resp1 = TransactionResponse.builder()
                    .id(id1)
                    .accountId("A")
                    .amount(new BigDecimal("10.00"))
                    .currency("USD")
                    .type(TransactionType.DEBIT)
                    .status(TransactionStatus.PENDING)
                    .timestamp(Instant.now())
                    .build();
            when(mockTransactionService.ingestTransaction(any())).thenReturn(resp1);

            TransactionRequest req1 = TransactionRequest.builder()
                    .id(id1)
                    .accountId("A") // length 1
                    .amount(new BigDecimal("10.00"))
                    .currency("USD")
                    .type(TransactionType.DEBIT)
                    .status(TransactionStatus.PENDING)
                    .timestamp(Instant.now())
                    .build();

            mockMvc.perform(post("/transactions")
                            .contentType(MediaType.APPLICATION_JSON)
                            .content(objectMapper.writeValueAsString(req1)))
                    .andExpect(status().isAccepted());

            String len64 = "X".repeat(64);
            UUID id2 = UUID.randomUUID();
            TransactionResponse resp2 = TransactionResponse.builder()
                    .id(id2)
                    .accountId(len64)
                    .amount(new BigDecimal("20.00"))
                    .currency("EUR")
                    .type(TransactionType.CREDIT)
                    .status(TransactionStatus.PENDING)
                    .timestamp(Instant.now())
                    .build();
            when(mockTransactionService.ingestTransaction(any())).thenReturn(resp2);

            TransactionRequest req2 = TransactionRequest.builder()
                    .id(id2)
                    .accountId(len64) // length 64
                    .amount(new BigDecimal("20.00"))
                    .currency("EUR")
                    .type(TransactionType.CREDIT)
                    .status(TransactionStatus.PENDING)
                    .timestamp(Instant.now())
                    .build();

            mockMvc.perform(post("/transactions")
                            .contentType(MediaType.APPLICATION_JSON)
                            .content(objectMapper.writeValueAsString(req2)))
                    .andExpect(status().isAccepted());
        }

        @ParameterizedTest(name = "Invalid currency code: [{0}]")
        @ValueSource(strings = {
                "usd",
                "Usd",
                "uSD",
                "US",
                "U",
                "USDD",
                "TOOLONG",
                "123",
                "U$D",
                "US ",
                " US",
                "---",
                "null"
        })
        @DisplayName("Challenge: Rejection of non-ISO-4217 uppercase 3-letter currency codes")
        void shouldRejectInvalidCurrencyCodes(String invalidCurrency) throws Exception {
            String json = """
                    {
                        "id": "%s",
                        "accountId": "ACC-TEST",
                        "amount": 100.00,
                        "currency": "%s",
                        "type": "DEBIT",
                        "timestamp": "2026-08-24T12:00:00Z",
                        "status": "PENDING"
                    }
                    """.formatted(UUID.randomUUID(), invalidCurrency);

            mockMvc.perform(post("/transactions")
                            .contentType(MediaType.APPLICATION_JSON)
                            .content(json))
                    .andExpect(status().isBadRequest())
                    .andExpect(jsonPath("$.status", is(400)))
                    .andExpect(jsonPath("$.errors", notNullValue()));

            verify(mockTransactionService, never()).ingestTransaction(any());
        }

        @ParameterizedTest(name = "Invalid enum value: [{0}] for field [{1}]")
        @CsvSource({
                "TRANSFER, type",
                "WITHDRAWAL, type",
                "debit, type",
                "credit, type",
                "COMPLETED, status",
                "FAILED, status",
                "pending, status",
                "UNKNOWN, status"
        })
        @DisplayName("Challenge: Rejection of invalid enum constants and lower-case enum names")
        void shouldRejectInvalidEnumConstants(String invalidEnum, String fieldName) throws Exception {
            String json;
            if ("type".equals(fieldName)) {
                json = """
                        {
                            "id": "%s",
                            "accountId": "ACC-TEST",
                            "amount": 100.00,
                            "currency": "USD",
                            "type": "%s",
                            "timestamp": "2026-08-24T12:00:00Z",
                            "status": "PENDING"
                        }
                        """.formatted(UUID.randomUUID(), invalidEnum);
            } else {
                json = """
                        {
                            "id": "%s",
                            "accountId": "ACC-TEST",
                            "amount": 100.00,
                            "currency": "USD",
                            "type": "DEBIT",
                            "timestamp": "2026-08-24T12:00:00Z",
                            "status": "%s"
                        }
                        """.formatted(UUID.randomUUID(), invalidEnum);
            }

            mockMvc.perform(post("/transactions")
                            .contentType(MediaType.APPLICATION_JSON)
                            .content(json))
                    .andExpect(status().isBadRequest())
                    .andExpect(jsonPath("$.status", is(400)))
                    .andExpect(jsonPath("$.title", is("Bad Request")));

            verify(mockTransactionService, never()).ingestTransaction(any());
        }

        @ParameterizedTest(name = "Malformed timestamp: [{0}]")
        @ValueSource(strings = {
                "not-a-timestamp",
                "2026-08-24",
                "2026-13-45T99:99:99Z",
                "24/08/2026 12:00:00",
                "2026-08-24T25:00:00Z",
                "INVALID_DATE"
        })
        @DisplayName("Challenge: Rejection of unparseable timestamp formats")
        void shouldRejectMalformedTimestamps(String badTimestamp) throws Exception {
            String json = """
                    {
                        "id": "%s",
                        "accountId": "ACC-TEST",
                        "amount": 100.00,
                        "currency": "USD",
                        "type": "DEBIT",
                        "timestamp": "%s",
                        "status": "PENDING"
                    }
                    """.formatted(UUID.randomUUID(), badTimestamp);

            mockMvc.perform(post("/transactions")
                            .contentType(MediaType.APPLICATION_JSON)
                            .content(json))
                    .andExpect(status().isBadRequest())
                    .andExpect(jsonPath("$.status", is(400)));

            verify(mockTransactionService, never()).ingestTransaction(any());
        }

        @Test
        @DisplayName("Challenge: Numeric string timestamps are accepted as epoch offsets by Jackson")
        void shouldAcceptNumericTimestampAsEpoch() throws Exception {
            UUID id = UUID.randomUUID();
            TransactionResponse resp = TransactionResponse.builder()
                    .id(id)
                    .accountId("ACC-EPOCH")
                    .amount(new BigDecimal("100.00"))
                    .currency("USD")
                    .type(TransactionType.DEBIT)
                    .status(TransactionStatus.PENDING)
                    .timestamp(Instant.ofEpochMilli(1700000000000L))
                    .build();
            when(mockTransactionService.ingestTransaction(any())).thenReturn(resp);

            String json = """
                    {
                        "id": "%s",
                        "accountId": "ACC-EPOCH",
                        "amount": 100.00,
                        "currency": "USD",
                        "type": "DEBIT",
                        "timestamp": "1700000000000",
                        "status": "PENDING"
                    }
                    """.formatted(id);

            mockMvc.perform(post("/transactions")
                            .contentType(MediaType.APPLICATION_JSON)
                            .content(json))
                    .andExpect(status().isAccepted());
        }

        @Test
        @DisplayName("Challenge: Ingestion accepts non-positive or large amounts as PENDING (delegated to ledger)")
        void shouldAcceptNonPositiveOrLargeAmountsAtIngestion() throws Exception {
            UUID id = UUID.randomUUID();
            TransactionResponse resp = TransactionResponse.builder()
                    .id(id)
                    .accountId("ACC-ZERO-AMT")
                    .amount(BigDecimal.ZERO)
                    .currency("USD")
                    .type(TransactionType.DEBIT)
                    .status(TransactionStatus.PENDING)
                    .timestamp(Instant.now())
                    .build();
            when(mockTransactionService.ingestTransaction(any())).thenReturn(resp);

            TransactionRequest req = TransactionRequest.builder()
                    .id(id)
                    .accountId("ACC-ZERO-AMT")
                    .amount(BigDecimal.ZERO)
                    .currency("USD")
                    .type(TransactionType.DEBIT)
                    .status(TransactionStatus.PENDING)
                    .timestamp(Instant.now())
                    .build();

            mockMvc.perform(post("/transactions")
                            .contentType(MediaType.APPLICATION_JSON)
                            .content(objectMapper.writeValueAsString(req)))
                    .andExpect(status().isAccepted())
                    .andExpect(jsonPath("$.status", is("PENDING")));
        }

        @Test
        @DisplayName("Challenge: Rejection of malformed JSON with syntax errors")
        void shouldRejectMalformedJsonSyntax() throws Exception {
            List<String> malformedJsonSnippets = List.of(
                    "{ \"id\": \"550e8400-e29b-41d4-a716-446655440000\", \"amount\": ",
                    "{ unquotedKey: \"value\" }",
                    "{ \"id\": \"550e8400-e29b-41d4-a716-446655440000\", }",
                    "not json at all"
            );

            for (String malformed : malformedJsonSnippets) {
                mockMvc.perform(post("/transactions")
                                .contentType(MediaType.APPLICATION_JSON)
                                .content(malformed))
                        .andExpect(status().isBadRequest())
                        .andExpect(jsonPath("$.status", is(400)))
                        .andExpect(jsonPath("$.title", is("Bad Request")));
            }
        }

        @ParameterizedTest(name = "Invalid path variable UUID: [{0}]")
        @ValueSource(strings = {
                "not-a-uuid",
                "12345",
                "550e8400-e29b-41d4-a716-44665544000Z",
                "null",
                "__proto__",
                "invalid-uuid-format-1234"
        })
        @DisplayName("Challenge: Rejection of non-UUID path variables in GET /transactions/{id}")
        void shouldRejectInvalidUuidInPathVariable(String badUuid) throws Exception {
            mockMvc.perform(get("/transactions/" + badUuid)
                            .accept(MediaType.APPLICATION_JSON))
                    .andExpect(status().isBadRequest())
                    .andExpect(jsonPath("$.status", is(400)))
                    .andExpect(jsonPath("$.title", is("Bad Request")));

            verify(mockTransactionService, never()).getTransaction(any());
        }
    }

    // =========================================================================
    // 2. In-Memory Store Concurrency & Thread-Safety Tests
    // =========================================================================
    @Nested
    @DisplayName("2. In-Memory Store Concurrent Access & Mutation Integrity")
    class InMemoryStoreConcurrencyChallenges {

        private InMemoryTransactionRepository repository;

        @BeforeEach
        void setUp() {
            repository = new InMemoryTransactionRepository();
        }

        @Test
        @DisplayName("Challenge: 100 concurrent threads saving distinct records concurrently")
        void shouldHandle100ConcurrentSavesWithoutDataLoss() throws Exception {
            int threadCount = 100;
            ExecutorService executor = Executors.newFixedThreadPool(32);
            CountDownLatch readyLatch = new CountDownLatch(threadCount);
            CountDownLatch startLatch = new CountDownLatch(1);

            List<UUID> ids = new ArrayList<>();
            for (int i = 0; i < threadCount; i++) {
                ids.add(UUID.randomUUID());
            }

            List<Future<?>> futures = new ArrayList<>();
            for (int i = 0; i < threadCount; i++) {
                final UUID id = ids.get(i);
                final int idx = i;
                futures.add(executor.submit(() -> {
                    readyLatch.countDown();
                    try {
                        startLatch.await();
                        TransactionRecord record = new TransactionRecord(
                                id,
                                "ACC-" + idx,
                                new BigDecimal("100.00"),
                                "USD",
                                TransactionType.DEBIT,
                                TransactionStatus.PENDING,
                                null,
                                Instant.now(),
                                null,
                                Instant.now()
                        );
                        repository.save(record);
                    } catch (InterruptedException e) {
                        Thread.currentThread().interrupt();
                    }
                }));
            }

            readyLatch.await(5, TimeUnit.SECONDS);
            startLatch.countDown();

            for (Future<?> f : futures) {
                f.get(5, TimeUnit.SECONDS);
            }
            executor.shutdown();

            assertThat(repository.count())
                    .as("All 100 records must be present in store")
                    .isEqualTo(threadCount);

            for (UUID id : ids) {
                assertThat(repository.existsById(id)).isTrue();
                assertThat(repository.findById(id)).isPresent();
            }
        }

        @Test
        @DisplayName("Challenge: 50 concurrent threads updating status of the SAME transaction simultaneously")
        void shouldHandleConcurrentStatusUpdatesOnSameTransaction() throws Exception {
            UUID id = UUID.randomUUID();
            Instant now = Instant.now();
            repository.save(new TransactionRecord(
                    id,
                    "ACC-CONCURRENT-STATUS",
                    new BigDecimal("50.00"),
                    "USD",
                    TransactionType.DEBIT,
                    TransactionStatus.PENDING,
                    null,
                    now,
                    null,
                    now
            ));

            int threadCount = 50;
            ExecutorService executor = Executors.newFixedThreadPool(20);
            CountDownLatch readyLatch = new CountDownLatch(threadCount);
            CountDownLatch startLatch = new CountDownLatch(1);

            List<Future<?>> futures = new ArrayList<>();
            for (int i = 0; i < threadCount; i++) {
                final int idx = i;
                futures.add(executor.submit(() -> {
                    readyLatch.countDown();
                    try {
                        startLatch.await();
                        TransactionStatus newStatus = (idx % 2 == 0) ? TransactionStatus.PROCESSED : TransactionStatus.REJECTED;
                        String reason = (idx % 2 == 0) ? null : "Reason-" + idx;
                        repository.updateStatus(id, newStatus, reason, Instant.now());
                    } catch (InterruptedException e) {
                        Thread.currentThread().interrupt();
                    }
                }));
            }

            readyLatch.await(5, TimeUnit.SECONDS);
            startLatch.countDown();

            for (Future<?> f : futures) {
                f.get(5, TimeUnit.SECONDS);
            }
            executor.shutdown();

            Optional<TransactionRecord> finalRecord = repository.findById(id);
            assertThat(finalRecord).isPresent();
            assertThat(finalRecord.get().getStatus()).isIn(TransactionStatus.PROCESSED, TransactionStatus.REJECTED);
            assertThat(finalRecord.get().getProcessedAt()).isNotNull();
            assertThat(repository.count()).isEqualTo(1);
        }

        @Test
        @DisplayName("Challenge: Mixed concurrent operations (Save, Update, Find, FindAll, Exists)")
        void shouldHandleMixedConcurrentWorkloadWithoutExceptions() throws Exception {
            int workersPerCategory = 20;
            int totalWorkers = workersPerCategory * 4;
            ExecutorService executor = Executors.newFixedThreadPool(32);
            CountDownLatch readyLatch = new CountDownLatch(totalWorkers);
            CountDownLatch startLatch = new CountDownLatch(1);

            ConcurrentLinkedQueue<UUID> createdIds = new ConcurrentLinkedQueue<>();
            List<Future<?>> futures = new ArrayList<>();

            // 1. Savers
            for (int i = 0; i < workersPerCategory; i++) {
                final int idx = i;
                futures.add(executor.submit(() -> {
                    readyLatch.countDown();
                    try {
                        startLatch.await();
                        for (int j = 0; j < 10; j++) {
                            UUID id = UUID.randomUUID();
                            createdIds.add(id);
                            repository.save(new TransactionRecord(
                                    id, "ACC-" + idx, new BigDecimal("100.00"), "USD",
                                    TransactionType.DEBIT, TransactionStatus.PENDING, null, Instant.now(), null, Instant.now()
                            ));
                        }
                    } catch (InterruptedException e) {
                        Thread.currentThread().interrupt();
                    }
                }));
            }

            // 2. Updaters
            for (int i = 0; i < workersPerCategory; i++) {
                futures.add(executor.submit(() -> {
                    readyLatch.countDown();
                    try {
                        startLatch.await();
                        for (int j = 0; j < 10; j++) {
                            UUID id = createdIds.peek();
                            if (id != null) {
                                repository.updateStatus(id, TransactionStatus.PROCESSED, null, Instant.now());
                            }
                        }
                    } catch (InterruptedException e) {
                        Thread.currentThread().interrupt();
                    }
                }));
            }

            // 3. FindById / Exists readers
            for (int i = 0; i < workersPerCategory; i++) {
                futures.add(executor.submit(() -> {
                    readyLatch.countDown();
                    try {
                        startLatch.await();
                        for (int j = 0; j < 10; j++) {
                            UUID id = createdIds.peek();
                            if (id != null) {
                                repository.findById(id);
                                repository.existsById(id);
                            }
                        }
                    } catch (InterruptedException e) {
                        Thread.currentThread().interrupt();
                    }
                }));
            }

            // 4. FindAll readers
            for (int i = 0; i < workersPerCategory; i++) {
                futures.add(executor.submit(() -> {
                    readyLatch.countDown();
                    try {
                        startLatch.await();
                        for (int j = 0; j < 5; j++) {
                            List<TransactionRecord> all = repository.findAll();
                            assertThat(all).isNotNull();
                        }
                    } catch (InterruptedException e) {
                        Thread.currentThread().interrupt();
                    }
                }));
            }

            readyLatch.await(5, TimeUnit.SECONDS);
            startLatch.countDown();

            for (Future<?> f : futures) {
                f.get(10, TimeUnit.SECONDS);
            }
            executor.shutdown();

            assertThat(repository.count()).isEqualTo(workersPerCategory * 10);
        }
    }

    // =========================================================================
    // 3. Service Layer Duplicate Handling & Event Coordination
    // =========================================================================
    @Nested
    @DisplayName("3. Service Layer Duplicate Conflict Handling & Event Coordination")
    class ServiceDuplicateAndCoordinationChallenges {

        private InMemoryTransactionRepository repository;
        private TransactionProducer mockProducer;
        private TransactionServiceImpl service;

        @BeforeEach
        void setUp() {
            repository = new InMemoryTransactionRepository();
            mockProducer = mock(TransactionProducer.class);
            service = new TransactionServiceImpl(repository, mockProducer);
        }

        @Test
        @DisplayName("Challenge: Sequential duplicate submission throws DuplicateTransactionException")
        void shouldRejectSequentialDuplicateSubmission() {
            UUID id = UUID.randomUUID();
            TransactionRequest req = TransactionRequest.builder()
                    .id(id)
                    .accountId("ACC-DUP-1")
                    .amount(new BigDecimal("100.00"))
                    .currency("USD")
                    .type(TransactionType.DEBIT)
                    .status(TransactionStatus.PENDING)
                    .timestamp(Instant.now())
                    .build();

            // First ingestion succeeds
            TransactionResponse resp1 = service.ingestTransaction(req);
            assertThat(resp1.getId()).isEqualTo(id);
            assertThat(resp1.getStatus()).isEqualTo(TransactionStatus.PENDING);
            verify(mockProducer, times(1)).publishTransactionCreated(any(TransactionCreatedEvent.class));

            // Second ingestion with same ID must throw DuplicateTransactionException
            assertThatThrownBy(() -> service.ingestTransaction(req))
                    .isInstanceOf(DuplicateTransactionException.class)
                    .hasMessageContaining(id.toString());

            // Producer must NOT have been called a second time
            verify(mockProducer, times(1)).publishTransactionCreated(any(TransactionCreatedEvent.class));
            assertThat(repository.count()).isEqualTo(1);
        }

        @Test
        @DisplayName("Challenge: Concurrent duplicate ingestion from 20 simultaneous threads")
        void shouldHandleConcurrentDuplicateIngestion() throws Exception {
            UUID id = UUID.randomUUID();
            TransactionRequest req = TransactionRequest.builder()
                    .id(id)
                    .accountId("ACC-RACE-DUP")
                    .amount(new BigDecimal("100.00"))
                    .currency("USD")
                    .type(TransactionType.DEBIT)
                    .status(TransactionStatus.PENDING)
                    .timestamp(Instant.now())
                    .build();

            int threadCount = 20;
            ExecutorService executor = Executors.newFixedThreadPool(10);
            CountDownLatch readyLatch = new CountDownLatch(threadCount);
            CountDownLatch startLatch = new CountDownLatch(1);

            AtomicInteger successCount = new AtomicInteger(0);
            AtomicInteger duplicateErrorCount = new AtomicInteger(0);
            List<Future<?>> futures = new ArrayList<>();

            for (int i = 0; i < threadCount; i++) {
                futures.add(executor.submit(() -> {
                    readyLatch.countDown();
                    try {
                        startLatch.await();
                        service.ingestTransaction(req);
                        successCount.incrementAndGet();
                    } catch (DuplicateTransactionException dte) {
                        duplicateErrorCount.incrementAndGet();
                    } catch (Exception e) {
                        throw new RuntimeException(e);
                    }
                }));
            }

            readyLatch.await(5, TimeUnit.SECONDS);
            startLatch.countDown();

            for (Future<?> f : futures) {
                f.get(5, TimeUnit.SECONDS);
            }
            executor.shutdown();

            assertThat(repository.count())
                    .as("Exactly 1 record must be stored in repository")
                    .isEqualTo(1);
            assertThat(successCount.get() + duplicateErrorCount.get())
                    .as("All 20 threads must have completed either successfully or with DuplicateTransactionException")
                    .isEqualTo(threadCount);
        }

        @Test
        @DisplayName("Challenge: Status update for unknown transaction ID is handled gracefully")
        void shouldHandleStatusUpdateForUnknownTransactionGracefully() {
            UUID unknownId = UUID.randomUUID();
            TransactionProcessedEvent processedEvent = TransactionProcessedEvent.success(
                    unknownId,
                    "ACC-UNKNOWN",
                    new BigDecimal("100.00"),
                    "USD",
                    TransactionType.DEBIT,
                    Instant.now()
            );

            // Must not throw any exception
            service.updateTransactionStatus(processedEvent);

            // Repository should still be empty
            assertThat(repository.count()).isEqualTo(0);
            assertThat(repository.findById(unknownId)).isEmpty();
        }

        @Test
        @DisplayName("Challenge: Status update properly reflects PROCESSED and REJECTED states")
        void shouldProperlyReflectStatusUpdates() {
            UUID id1 = UUID.randomUUID();
            UUID id2 = UUID.randomUUID();
            Instant now = Instant.now();

            TransactionRequest req1 = TransactionRequest.builder()
                    .id(id1)
                    .accountId("ACC-1")
                    .amount(new BigDecimal("100.00"))
                    .currency("USD")
                    .type(TransactionType.DEBIT)
                    .status(TransactionStatus.PENDING)
                    .timestamp(now)
                    .build();

            TransactionRequest req2 = TransactionRequest.builder()
                    .id(id2)
                    .accountId("ACC-2")
                    .amount(new BigDecimal("200.00"))
                    .currency("USD")
                    .type(TransactionType.CREDIT)
                    .status(TransactionStatus.PENDING)
                    .timestamp(now)
                    .build();

            service.ingestTransaction(req1);
            service.ingestTransaction(req2);

            // Process 1: PROCESSED
            Instant processedAt = now.plusSeconds(1);
            service.updateTransactionStatus(TransactionProcessedEvent.success(
                    id1, "ACC-1", new BigDecimal("100.00"), "USD", TransactionType.DEBIT, processedAt
            ));

            // Process 2: REJECTED
            service.updateTransactionStatus(TransactionProcessedEvent.rejected(
                    id2, "ACC-2", new BigDecimal("200.00"), "USD", TransactionType.CREDIT, "Rate limit exceeded", processedAt
            ));

            TransactionResponse resp1 = service.getTransaction(id1);
            assertThat(resp1.getStatus()).isEqualTo(TransactionStatus.PROCESSED);
            assertThat(resp1.getRejectionReason()).isNull();
            assertThat(resp1.getProcessedAt()).isEqualTo(processedAt);

            TransactionResponse resp2 = service.getTransaction(id2);
            assertThat(resp2.getStatus()).isEqualTo(TransactionStatus.REJECTED);
            assertThat(resp2.getRejectionReason()).isEqualTo("Rate limit exceeded");
            assertThat(resp2.getProcessedAt()).isEqualTo(processedAt);
        }

        @Test
        @DisplayName("Challenge: getTransaction throws TransactionNotFoundException when ID does not exist")
        void shouldThrowTransactionNotFoundExceptionOnMissingId() {
            UUID missingId = UUID.randomUUID();
            assertThatThrownBy(() -> service.getTransaction(missingId))
                    .isInstanceOf(TransactionNotFoundException.class)
                    .hasMessageContaining(missingId.toString());
        }
    }

    // =========================================================================
    // 4. Correlation ID Filter, MDC Context & Tracing Isolation
    // =========================================================================
    @Nested
    @DisplayName("4. Correlation ID Filter Header Propagation & MDC Lifecycle")
    class CorrelationIdAdversarialChallenges {

        private Tracer mockTracer;
        private CorrelationIdFilter filter;

        @BeforeEach
        void setUp() {
            mockTracer = mock(Tracer.class);
            filter = new CorrelationIdFilter(mockTracer);
            MDC.clear();
        }

        @Test
        @DisplayName("Challenge: Custom X-Correlation-ID is propagated to response and MDC and cleaned up after execution")
        void shouldPropagateAndCleanUpCustomCorrelationId() throws ServletException, IOException {
            MockHttpServletRequest request = new MockHttpServletRequest();
            MockHttpServletResponse response = new MockHttpServletResponse();
            String customId = "trace-uuid-" + UUID.randomUUID();
            request.addHeader(CorrelationIdFilter.CORRELATION_ID_HEADER, customId);

            AtomicReference<String> mdcDuringChain = new AtomicReference<>();
            FilterChain chain = (req, res) -> {
                mdcDuringChain.set(MDC.get(CorrelationIdFilter.CORRELATION_ID_MDC_KEY));
            };

            filter.doFilter(request, response, chain);

            assertThat(response.getHeader(CorrelationIdFilter.CORRELATION_ID_HEADER)).isEqualTo(customId);
            assertThat(mdcDuringChain.get()).isEqualTo(customId);
            assertThat(MDC.get(CorrelationIdFilter.CORRELATION_ID_MDC_KEY))
                    .as("MDC must be cleared after filter completion")
                    .isNull();
        }

        @ParameterizedTest(name = "Blank or whitespace header: [{0}]")
        @ValueSource(strings = {
                "",
                " ",
                "   ",
                "\t\r\n"
        })
        @DisplayName("Challenge: Blank / whitespace correlation ID headers generate a new valid UUID")
        void shouldGenerateValidUuidWhenHeaderIsBlankOrWhitespace(String blankHeader) throws ServletException, IOException {
            MockHttpServletRequest request = new MockHttpServletRequest();
            MockHttpServletResponse response = new MockHttpServletResponse();
            request.addHeader(CorrelationIdFilter.CORRELATION_ID_HEADER, blankHeader);

            AtomicReference<String> mdcDuringChain = new AtomicReference<>();
            FilterChain chain = (req, res) -> {
                mdcDuringChain.set(MDC.get(CorrelationIdFilter.CORRELATION_ID_MDC_KEY));
            };

            filter.doFilter(request, response, chain);

            String generatedId = response.getHeader(CorrelationIdFilter.CORRELATION_ID_HEADER);
            assertThat(generatedId).isNotNull().isNotBlank();
            assertThat(UUID.fromString(generatedId)).isNotNull();
            assertThat(mdcDuringChain.get()).isEqualTo(generatedId);
            assertThat(MDC.get(CorrelationIdFilter.CORRELATION_ID_MDC_KEY)).isNull();
        }

        @Test
        @DisplayName("Challenge: MDC is reliably cleared even when filter chain throws an unhandled exception")
        void shouldCleanUpMdcEvenOnChainException() {
            MockHttpServletRequest request = new MockHttpServletRequest();
            MockHttpServletResponse response = new MockHttpServletResponse();
            request.addHeader(CorrelationIdFilter.CORRELATION_ID_HEADER, "faulty-request-id");

            FilterChain faultyChain = (req, res) -> {
                throw new RuntimeException("Simulated filter chain failure");
            };

            assertThatThrownBy(() -> filter.doFilter(request, response, faultyChain))
                    .isInstanceOf(RuntimeException.class)
                    .hasMessage("Simulated filter chain failure");

            assertThat(MDC.get(CorrelationIdFilter.CORRELATION_ID_MDC_KEY))
                    .as("MDC must be cleared even when downstream chain throws")
                    .isNull();
        }

        @Test
        @DisplayName("Challenge: Multi-threaded requests do not leak correlation IDs across thread boundaries")
        void shouldIsolateCorrelationIdsAcrossMultipleConcurrentThreads() throws Exception {
            int threadCount = 50;
            ExecutorService executor = Executors.newFixedThreadPool(16);
            CountDownLatch readyLatch = new CountDownLatch(threadCount);
            CountDownLatch startLatch = new CountDownLatch(1);

            Map<String, String> observedMdcPerCorrelationId = new ConcurrentHashMap<>();
            List<Future<?>> futures = new ArrayList<>();

            for (int i = 0; i < threadCount; i++) {
                final String threadCorrId = "corr-thread-" + i + "-" + UUID.randomUUID();
                futures.add(executor.submit(() -> {
                    readyLatch.countDown();
                    try {
                        startLatch.await();
                        MockHttpServletRequest req = new MockHttpServletRequest();
                        MockHttpServletResponse res = new MockHttpServletResponse();
                        req.addHeader(CorrelationIdFilter.CORRELATION_ID_HEADER, threadCorrId);

                        filter.doFilter(req, res, (r, s) -> {
                            String mdcVal = MDC.get(CorrelationIdFilter.CORRELATION_ID_MDC_KEY);
                            observedMdcPerCorrelationId.put(threadCorrId, mdcVal != null ? mdcVal : "NULL");
                        });
                    } catch (Exception e) {
                        throw new RuntimeException(e);
                    }
                }));
            }

            readyLatch.await(5, TimeUnit.SECONDS);
            startLatch.countDown();

            for (Future<?> f : futures) {
                f.get(5, TimeUnit.SECONDS);
            }
            executor.shutdown();

            assertThat(observedMdcPerCorrelationId).hasSize(threadCount);
            observedMdcPerCorrelationId.forEach((expectedId, actualMdc) -> {
                assertThat(actualMdc)
                        .as("Thread correlation ID must match MDC context exactly")
                        .isEqualTo(expectedId);
            });
        }
    }
}
