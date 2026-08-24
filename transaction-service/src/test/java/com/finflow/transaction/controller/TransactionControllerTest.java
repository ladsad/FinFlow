package com.finflow.transaction.controller;

import com.fasterxml.jackson.databind.ObjectMapper;
import com.finflow.common.dto.TransactionRequest;
import com.finflow.common.dto.TransactionResponse;
import com.finflow.common.enums.TransactionStatus;
import com.finflow.common.enums.TransactionType;
import com.finflow.transaction.config.CorrelationIdFilter;
import com.finflow.transaction.exception.DuplicateTransactionException;
import com.finflow.transaction.exception.GlobalExceptionHandler;
import com.finflow.transaction.exception.TransactionNotFoundException;
import com.finflow.transaction.service.TransactionService;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Nested;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.autoconfigure.web.servlet.WebMvcTest;
import org.springframework.boot.test.mock.mockito.MockBean;
import org.springframework.context.annotation.Import;
import org.springframework.http.MediaType;
import org.springframework.test.web.servlet.MockMvc;

import java.math.BigDecimal;
import java.time.Instant;
import java.util.UUID;

import static org.hamcrest.Matchers.containsString;
import static org.hamcrest.Matchers.hasSize;
import static org.hamcrest.Matchers.is;
import static org.hamcrest.Matchers.notNullValue;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;
import static org.springframework.test.web.servlet.request.MockMvcRequestBuilders.get;
import static org.springframework.test.web.servlet.request.MockMvcRequestBuilders.post;
import static org.springframework.test.web.servlet.result.MockMvcResultMatchers.header;
import static org.springframework.test.web.servlet.result.MockMvcResultMatchers.jsonPath;
import static org.springframework.test.web.servlet.result.MockMvcResultMatchers.status;

@WebMvcTest(controllers = TransactionController.class)
@Import({GlobalExceptionHandler.class, CorrelationIdFilter.class})
class TransactionControllerTest {

    @Autowired
    private MockMvc mockMvc;

    @Autowired
    private ObjectMapper objectMapper;

    @MockBean
    private TransactionService transactionService;

    private UUID transactionId;
    private TransactionRequest validRequest;
    private TransactionResponse acceptedResponse;

    @BeforeEach
    void setUp() {
        transactionId = UUID.randomUUID();
        Instant now = Instant.parse("2026-08-24T10:00:00Z");

        validRequest = TransactionRequest.builder()
                .id(transactionId)
                .accountId("ACC-123456")
                .amount(new BigDecimal("250.75"))
                .currency("USD")
                .type(TransactionType.DEBIT)
                .status(TransactionStatus.PENDING)
                .timestamp(now)
                .build();

        acceptedResponse = TransactionResponse.builder()
                .id(transactionId)
                .accountId("ACC-123456")
                .amount(new BigDecimal("250.75"))
                .currency("USD")
                .type(TransactionType.DEBIT)
                .status(TransactionStatus.PENDING)
                .timestamp(now)
                .build();
    }

    @Nested
    @DisplayName("POST /transactions — Ingestion Endpoint")
    class IngestionEndpointTests {

        @Test
        @DisplayName("Should return 202 Accepted when valid payload is submitted")
        void shouldReturn202AcceptedOnValidPayload() throws Exception {
            when(transactionService.ingestTransaction(any(TransactionRequest.class)))
                    .thenReturn(acceptedResponse);

            mockMvc.perform(post("/transactions")
                            .contentType(MediaType.APPLICATION_JSON)
                            .content(objectMapper.writeValueAsString(validRequest))
                            .header("X-Correlation-ID", "corr-test-123"))
                    .andExpect(status().isAccepted())
                    .andExpect(header().string("X-Correlation-ID", "corr-test-123"))
                    .andExpect(jsonPath("$.id", is(transactionId.toString())))
                    .andExpect(jsonPath("$.accountId", is("ACC-123456")))
                    .andExpect(jsonPath("$.amount", is(250.75)))
                    .andExpect(jsonPath("$.currency", is("USD")))
                    .andExpect(jsonPath("$.type", is("DEBIT")))
                    .andExpect(jsonPath("$.status", is("PENDING")))
                    .andExpect(jsonPath("$.timestamp", notNullValue()));

            verify(transactionService).ingestTransaction(any(TransactionRequest.class));
        }

        @Test
        @DisplayName("Should generate correlation ID header if omitted in request")
        void shouldGenerateCorrelationIdHeaderIfOmitted() throws Exception {
            when(transactionService.ingestTransaction(any(TransactionRequest.class)))
                    .thenReturn(acceptedResponse);

            mockMvc.perform(post("/transactions")
                            .contentType(MediaType.APPLICATION_JSON)
                            .content(objectMapper.writeValueAsString(validRequest)))
                    .andExpect(status().isAccepted())
                    .andExpect(header().exists("X-Correlation-ID"));
        }

        @Test
        @DisplayName("Should return 409 Conflict when duplicate transaction ID is submitted")
        void shouldReturn409ConflictOnDuplicateId() throws Exception {
            when(transactionService.ingestTransaction(any(TransactionRequest.class)))
                    .thenThrow(new DuplicateTransactionException(transactionId));

            mockMvc.perform(post("/transactions")
                            .contentType(MediaType.APPLICATION_JSON)
                            .content(objectMapper.writeValueAsString(validRequest)))
                    .andExpect(status().isConflict())
                    .andExpect(jsonPath("$.status", is(409)))
                    .andExpect(jsonPath("$.title", is("Conflict")))
                    .andExpect(jsonPath("$.detail", containsString("already submitted")));
        }

        @Test
        @DisplayName("Should return 400 Bad Request when mandatory fields are null or blank")
        void shouldReturn400BadRequestOnMissingFields() throws Exception {
            TransactionRequest invalid = new TransactionRequest();

            mockMvc.perform(post("/transactions")
                            .contentType(MediaType.APPLICATION_JSON)
                            .content(objectMapper.writeValueAsString(invalid)))
                    .andExpect(status().isBadRequest())
                    .andExpect(jsonPath("$.status", is(400)))
                    .andExpect(jsonPath("$.title", is("Bad Request")))
                    .andExpect(jsonPath("$.errors", notNullValue()));

            verify(transactionService, never()).ingestTransaction(any());
        }

        @ParameterizedTest(name = "Invalid currency code: {0}")
        @ValueSource(strings = {"US", "TOOLONG", "usd", "123", "US$", ""})
        @DisplayName("Should return 400 Bad Request when currency is not valid 3-letter ISO-4217")
        void shouldReturn400OnInvalidCurrency(String invalidCurrency) throws Exception {
            validRequest.setCurrency(invalidCurrency);

            mockMvc.perform(post("/transactions")
                            .contentType(MediaType.APPLICATION_JSON)
                            .content(objectMapper.writeValueAsString(validRequest)))
                    .andExpect(status().isBadRequest())
                    .andExpect(jsonPath("$.status", is(400)))
                    .andExpect(jsonPath("$.errors", notNullValue()));

            verify(transactionService, never()).ingestTransaction(any());
        }

        @Test
        @DisplayName("Should return 400 Bad Request on malformed JSON payload")
        void shouldReturn400OnMalformedJson() throws Exception {
            String malformedJson = "{ \"id\": \"not-a-uuid\", \"amount\": \"abc\" ";

            mockMvc.perform(post("/transactions")
                            .contentType(MediaType.APPLICATION_JSON)
                            .content(malformedJson))
                    .andExpect(status().isBadRequest())
                    .andExpect(jsonPath("$.status", is(400)))
                    .andExpect(jsonPath("$.title", is("Bad Request")));

            verify(transactionService, never()).ingestTransaction(any());
        }
    }

    @Nested
    @DisplayName("GET /transactions/{id} — Status Query Endpoint")
    class StatusQueryEndpointTests {

        @Test
        @DisplayName("Should return 200 OK with transaction details when found")
        void shouldReturn200OkWhenTransactionFound() throws Exception {
            when(transactionService.getTransaction(transactionId))
                    .thenReturn(acceptedResponse);

            mockMvc.perform(get("/transactions/{id}", transactionId)
                            .accept(MediaType.APPLICATION_JSON))
                    .andExpect(status().isOk())
                    .andExpect(jsonPath("$.id", is(transactionId.toString())))
                    .andExpect(jsonPath("$.accountId", is("ACC-123456")))
                    .andExpect(jsonPath("$.status", is("PENDING")));

            verify(transactionService).getTransaction(transactionId);
        }

        @Test
        @DisplayName("Should return 404 Not Found when transaction is not present in local store")
        void shouldReturn404NotFoundWhenTransactionDoesNotExist() throws Exception {
            UUID missingId = UUID.randomUUID();
            when(transactionService.getTransaction(missingId))
                    .thenThrow(new TransactionNotFoundException(missingId));

            mockMvc.perform(get("/transactions/{id}", missingId)
                            .accept(MediaType.APPLICATION_JSON))
                    .andExpect(status().isNotFound())
                    .andExpect(jsonPath("$.status", is(404)))
                    .andExpect(jsonPath("$.title", is("Not Found")))
                    .andExpect(jsonPath("$.detail", containsString("not found")));
        }

        @Test
        @DisplayName("Should return 400 Bad Request when path variable is not a valid UUID")
        void shouldReturn400OnInvalidUuidPath() throws Exception {
            mockMvc.perform(get("/transactions/not-a-valid-uuid")
                            .accept(MediaType.APPLICATION_JSON))
                    .andExpect(status().isBadRequest())
                    .andExpect(jsonPath("$.status", is(400)));
        }
    }
}
