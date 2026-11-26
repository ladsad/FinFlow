package com.finflow.transaction.integration;

import com.fasterxml.jackson.databind.ObjectMapper;
import com.finflow.common.dto.TransactionRequest;
import com.finflow.common.enums.RejectionReason;
import com.finflow.common.enums.TransactionStatus;
import com.finflow.common.enums.TransactionType;
import com.finflow.common.events.TransactionCreatedEvent;
import com.finflow.common.events.TransactionProcessedEvent;
import com.finflow.transaction.repository.TransactionRepository;
import org.apache.kafka.clients.consumer.Consumer;
import org.apache.kafka.clients.consumer.ConsumerConfig;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.clients.consumer.ConsumerRecords;
import org.apache.kafka.common.serialization.StringDeserializer;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.boot.test.autoconfigure.web.servlet.AutoConfigureMockMvc;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.http.MediaType;
import org.springframework.kafka.core.DefaultKafkaConsumerFactory;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.kafka.support.serializer.ErrorHandlingDeserializer;
import org.springframework.kafka.support.serializer.JsonDeserializer;
import org.springframework.test.annotation.DirtiesContext;
import org.springframework.test.context.DynamicPropertyRegistry;
import org.springframework.test.context.DynamicPropertySource;
import org.springframework.test.web.servlet.MockMvc;
import org.testcontainers.containers.KafkaContainer;
import org.testcontainers.junit.jupiter.Container;
import org.testcontainers.junit.jupiter.Testcontainers;
import org.testcontainers.utility.DockerImageName;

import java.math.BigDecimal;
import java.time.Duration;
import java.time.Instant;
import java.util.Collections;
import java.util.HashMap;
import java.util.Map;
import java.util.UUID;
import java.util.concurrent.TimeUnit;

import static org.assertj.core.api.Assertions.assertThat;
import static org.awaitility.Awaitility.await;
import static org.hamcrest.Matchers.is;
import static org.springframework.test.web.servlet.request.MockMvcRequestBuilders.get;
import static org.springframework.test.web.servlet.request.MockMvcRequestBuilders.post;
import static org.springframework.test.web.servlet.result.MockMvcResultMatchers.jsonPath;
import static org.springframework.test.web.servlet.result.MockMvcResultMatchers.status;

@SpringBootTest(webEnvironment = SpringBootTest.WebEnvironment.RANDOM_PORT)
@AutoConfigureMockMvc
@Testcontainers
@DirtiesContext(classMode = DirtiesContext.ClassMode.AFTER_CLASS)
class TransactionIntegrationTest {

    @Container
    static KafkaContainer kafka = new KafkaContainer(DockerImageName.parse("confluentinc/cp-kafka:7.6.1"));

    @DynamicPropertySource
    static void overrideKafkaProperties(DynamicPropertyRegistry registry) {
        registry.add("spring.kafka.bootstrap-servers", kafka::getBootstrapServers);
    }

    @Autowired
    private MockMvc mockMvc;

    @Autowired
    private ObjectMapper objectMapper;

    @Autowired
    private KafkaTemplate<String, Object> kafkaTemplate;

    @Autowired
    private TransactionRepository transactionRepository;

    @Value("${finflow.kafka.topics.transactions-created:transactions.created}")
    private String transactionsCreatedTopic;

    @Value("${finflow.kafka.topics.transactions-processed:transactions.processed}")
    private String transactionsProcessedTopic;

    private Consumer<String, TransactionCreatedEvent> testCreatedEventConsumer;

    @BeforeEach
    void setUp() {
        Map<String, Object> consumerProps = new HashMap<>();
        consumerProps.put(ConsumerConfig.BOOTSTRAP_SERVERS_CONFIG, kafka.getBootstrapServers());
        consumerProps.put(ConsumerConfig.GROUP_ID_CONFIG, "tx-integration-test-group-" + UUID.randomUUID());
        consumerProps.put(ConsumerConfig.AUTO_OFFSET_RESET_CONFIG, "earliest");
        consumerProps.put(ConsumerConfig.KEY_DESERIALIZER_CLASS_CONFIG, ErrorHandlingDeserializer.class);
        consumerProps.put(ConsumerConfig.VALUE_DESERIALIZER_CLASS_CONFIG, ErrorHandlingDeserializer.class);
        consumerProps.put(ErrorHandlingDeserializer.KEY_DESERIALIZER_CLASS, StringDeserializer.class);
        consumerProps.put(ErrorHandlingDeserializer.VALUE_DESERIALIZER_CLASS, JsonDeserializer.class);
        consumerProps.put(JsonDeserializer.TRUSTED_PACKAGES, "com.finflow.*,java.util,java.lang");
        consumerProps.put(JsonDeserializer.USE_TYPE_INFO_HEADERS, true);

        DefaultKafkaConsumerFactory<String, TransactionCreatedEvent> cf = new DefaultKafkaConsumerFactory<>(consumerProps);
        testCreatedEventConsumer = cf.createConsumer();
        testCreatedEventConsumer.subscribe(Collections.singletonList(transactionsCreatedTopic));
    }

    @AfterEach
    void tearDown() {
        if (testCreatedEventConsumer != null) {
            testCreatedEventConsumer.close();
        }
    }

    @Test
    @DisplayName("Full Cycle: HTTP Ingest -> Kafka transactions.created -> Simulate transactions.processed -> Store Update -> HTTP Query")
    void testFullLifecycle_HttpIngest_KafkaProduce_KafkaConsume_StoreUpdate() throws Exception {
        UUID transactionId = UUID.randomUUID();
        String accountId = "ACC-IT-" + UUID.randomUUID().toString().substring(0, 8);
        BigDecimal amount = new BigDecimal("250.75");
        Instant now = Instant.now();

        TransactionRequest request = new TransactionRequest(
                transactionId,
                accountId,
                amount,
                "USD",
                TransactionType.DEBIT,
                now,
                TransactionStatus.PENDING
        );

        // 1. Post transaction via HTTP
        mockMvc.perform(post("/transactions")
                        .contentType(MediaType.APPLICATION_JSON)
                        .header("X-Correlation-ID", "corr-" + transactionId)
                        .content(objectMapper.writeValueAsString(request)))
                .andExpect(status().isAccepted())
                .andExpect(jsonPath("$.id", is(transactionId.toString())))
                .andExpect(jsonPath("$.accountId", is(accountId)))
                .andExpect(jsonPath("$.status", is("PENDING")));

        // 2. Verify Kafka publication to 'transactions.created'
        await().atMost(10, TimeUnit.SECONDS).pollInterval(Duration.ofMillis(200)).untilAsserted(() -> {
            ConsumerRecords<String, TransactionCreatedEvent> records = testCreatedEventConsumer.poll(Duration.ofMillis(200));
            boolean found = false;
            for (ConsumerRecord<String, TransactionCreatedEvent> record : records) {
                if (record.value() != null && transactionId.equals(record.value().id())) {
                    assertThat(record.value().accountId()).isEqualTo(accountId);
                    assertThat(record.value().amount()).isEqualByComparingTo(amount);
                    assertThat(record.value().currency()).isEqualTo("USD");
                    assertThat(record.value().type()).isEqualTo(TransactionType.DEBIT);
                    found = true;
                    break;
                }
            }
            assertThat(found).isTrue();
        });

        // 3. Simulate Ledger Service publishing to 'transactions.processed'
        Instant processedAt = Instant.now();
        TransactionProcessedEvent processedEvent = TransactionProcessedEvent.success(
                transactionId,
                accountId,
                amount,
                "USD",
                TransactionType.DEBIT,
                processedAt
        );

        kafkaTemplate.send(transactionsProcessedTopic, accountId, processedEvent).get(5, TimeUnit.SECONDS);

        // 4. Verify transaction-service consumed event and updated local store via GET endpoint
        await().atMost(10, TimeUnit.SECONDS).pollInterval(Duration.ofMillis(200)).untilAsserted(() -> {
            mockMvc.perform(get("/transactions/{id}", transactionId)
                            .accept(MediaType.APPLICATION_JSON))
                    .andExpect(status().isOk())
                    .andExpect(jsonPath("$.id", is(transactionId.toString())))
                    .andExpect(jsonPath("$.status", is("PROCESSED")))
                    .andExpect(jsonPath("$.processedAt").exists());
        });
    }

    @Test
    @DisplayName("Rejected Transaction: Ingest -> Publish Processed (REJECTED) -> Store Updates to REJECTED")
    void testRejectedTransaction_StoreUpdateAndQuery() throws Exception {
        UUID transactionId = UUID.randomUUID();
        String accountId = "ACC-REJ-" + UUID.randomUUID().toString().substring(0, 8);
        BigDecimal amount = new BigDecimal("12000.00");
        Instant now = Instant.now();

        TransactionRequest request = new TransactionRequest(
                transactionId,
                accountId,
                amount,
                "EUR",
                TransactionType.CREDIT,
                now,
                TransactionStatus.PENDING
        );

        mockMvc.perform(post("/transactions")
                        .contentType(MediaType.APPLICATION_JSON)
                        .content(objectMapper.writeValueAsString(request)))
                .andExpect(status().isAccepted())
                .andExpect(jsonPath("$.status", is("PENDING")));

        // Simulate Ledger publishing REJECTED event
        TransactionProcessedEvent rejectedEvent = TransactionProcessedEvent.rejected(
                transactionId,
                accountId,
                amount,
                "EUR",
                TransactionType.CREDIT,
                RejectionReason.EXCEEDS_MAX_AMOUNT_LIMIT.name(),
                Instant.now()
        );

        kafkaTemplate.send(transactionsProcessedTopic, accountId, rejectedEvent).get(5, TimeUnit.SECONDS);

        // Verify GET returns REJECTED status with rejection reason
        await().atMost(10, TimeUnit.SECONDS).pollInterval(Duration.ofMillis(200)).untilAsserted(() -> {
            mockMvc.perform(get("/transactions/{id}", transactionId)
                            .accept(MediaType.APPLICATION_JSON))
                    .andExpect(status().isOk())
                    .andExpect(jsonPath("$.id", is(transactionId.toString())))
                    .andExpect(jsonPath("$.status", is("REJECTED")))
                    .andExpect(jsonPath("$.rejectionReason", is(RejectionReason.EXCEEDS_MAX_AMOUNT_LIMIT.name())));
        });
    }

    @Test
    @DisplayName("Duplicate Transaction Ingestion Returns HTTP 409 Conflict")
    void testDuplicateTransactionRejection_Http409() throws Exception {
        UUID transactionId = UUID.randomUUID();
        String accountId = "ACC-DUP-" + UUID.randomUUID().toString().substring(0, 8);

        TransactionRequest request = new TransactionRequest(
                transactionId,
                accountId,
                new BigDecimal("50.00"),
                "USD",
                TransactionType.DEBIT,
                Instant.now(),
                TransactionStatus.PENDING
        );

        // 1st request succeeds with 202
        mockMvc.perform(post("/transactions")
                        .contentType(MediaType.APPLICATION_JSON)
                        .content(objectMapper.writeValueAsString(request)))
                .andExpect(status().isAccepted());

        // 2nd duplicate request returns 409 Conflict
        mockMvc.perform(post("/transactions")
                        .contentType(MediaType.APPLICATION_JSON)
                        .content(objectMapper.writeValueAsString(request)))
                .andExpect(status().isConflict())
                .andExpect(jsonPath("$.status", is(409)))
                .andExpect(jsonPath("$.detail").value(org.hamcrest.Matchers.containsString(transactionId.toString())));
    }

    @Test
    @DisplayName("Invalid Payload Returns HTTP 400 Bad Request")
    void testInvalidPayloadRejection_Http400() throws Exception {
        // Missing accountId, non-positive amount
        String invalidJson = """
                {
                    "id": "%s",
                    "accountId": "",
                    "amount": -10.00,
                    "currency": "INVALID",
                    "type": "DEBIT",
                    "timestamp": "%s",
                    "status": "PENDING"
                }
                """.formatted(UUID.randomUUID(), Instant.now());

        mockMvc.perform(post("/transactions")
                        .contentType(MediaType.APPLICATION_JSON)
                        .content(invalidJson))
                .andExpect(status().isBadRequest())
                .andExpect(jsonPath("$.status", is(400)))
                .andExpect(jsonPath("$.errors").isArray());
    }

    @Test
    @DisplayName("Query Non-Existent Transaction Returns HTTP 404 Not Found")
    void testTransactionNotFound_Http404() throws Exception {
        UUID nonExistentId = UUID.randomUUID();

        mockMvc.perform(get("/transactions/{id}", nonExistentId)
                        .accept(MediaType.APPLICATION_JSON))
                .andExpect(status().isNotFound())
                .andExpect(jsonPath("$.status", is(404)));
    }
}
