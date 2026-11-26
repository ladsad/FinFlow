package com.finflow.ledger.integration;

import com.finflow.common.enums.RejectionReason;
import com.finflow.common.enums.TransactionStatus;
import com.finflow.common.enums.TransactionType;
import com.finflow.common.events.TransactionCreatedEvent;
import com.finflow.common.events.TransactionProcessedEvent;
import com.finflow.ledger.entity.LedgerEntry;
import com.finflow.ledger.ratelimit.SlidingWindowRateLimiter;
import com.finflow.ledger.repository.LedgerRepository;
import com.finflow.ledger.repository.OutboxEventRepository;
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
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.kafka.core.DefaultKafkaConsumerFactory;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.kafka.support.serializer.ErrorHandlingDeserializer;
import org.springframework.kafka.support.serializer.JsonDeserializer;
import org.springframework.test.annotation.DirtiesContext;
import org.springframework.test.context.DynamicPropertyRegistry;
import org.springframework.test.context.DynamicPropertySource;
import org.testcontainers.containers.KafkaContainer;
import org.testcontainers.containers.PostgreSQLContainer;
import org.testcontainers.junit.jupiter.Container;
import org.testcontainers.junit.jupiter.Testcontainers;
import org.testcontainers.utility.DockerImageName;

import java.math.BigDecimal;
import java.time.Duration;
import java.time.Instant;
import java.time.temporal.ChronoUnit;
import java.util.Collections;
import java.util.HashMap;
import java.util.Map;
import java.util.Optional;
import java.util.UUID;
import java.util.concurrent.TimeUnit;

import static org.assertj.core.api.Assertions.assertThat;
import static org.awaitility.Awaitility.await;

@SpringBootTest
@Testcontainers
@DirtiesContext(classMode = DirtiesContext.ClassMode.AFTER_CLASS)
class LedgerIntegrationTest {

    @Container
    static KafkaContainer kafka = new KafkaContainer(DockerImageName.parse("confluentinc/cp-kafka:7.6.1"));

    @Container
    static PostgreSQLContainer<?> postgres = new PostgreSQLContainer<>(DockerImageName.parse("postgres:16-alpine"))
            .withDatabaseName("finflow_db")
            .withUsername("finflow")
            .withPassword("finflow_password");

    @DynamicPropertySource
    static void overrideProperties(DynamicPropertyRegistry registry) {
        registry.add("spring.kafka.bootstrap-servers", kafka::getBootstrapServers);
        registry.add("spring.datasource.url", postgres::getJdbcUrl);
        registry.add("spring.datasource.username", postgres::getUsername);
        registry.add("spring.datasource.password", postgres::getPassword);
    }

    @Autowired
    private KafkaTemplate<String, Object> kafkaTemplate;

    @Autowired
    private LedgerRepository ledgerRepository;

    @Autowired
    private OutboxEventRepository outboxEventRepository;

    @Autowired
    private SlidingWindowRateLimiter rateLimiter;

    @Value("${finflow.kafka.topics.transactions-created:transactions.created}")
    private String transactionsCreatedTopic;

    @Value("${finflow.kafka.topics.transactions-processed:transactions.processed}")
    private String transactionsProcessedTopic;

    private Consumer<String, TransactionProcessedEvent> testProcessedEventConsumer;

    @BeforeEach
    void setUp() {
        outboxEventRepository.deleteAll();
        ledgerRepository.deleteAll();
        rateLimiter.reset();

        Map<String, Object> consumerProps = new HashMap<>();
        consumerProps.put(ConsumerConfig.BOOTSTRAP_SERVERS_CONFIG, kafka.getBootstrapServers());
        consumerProps.put(ConsumerConfig.GROUP_ID_CONFIG, "ledger-it-processed-group-" + UUID.randomUUID());
        consumerProps.put(ConsumerConfig.AUTO_OFFSET_RESET_CONFIG, "earliest");
        consumerProps.put(ConsumerConfig.KEY_DESERIALIZER_CLASS_CONFIG, ErrorHandlingDeserializer.class);
        consumerProps.put(ConsumerConfig.VALUE_DESERIALIZER_CLASS_CONFIG, ErrorHandlingDeserializer.class);
        consumerProps.put(ErrorHandlingDeserializer.KEY_DESERIALIZER_CLASS, StringDeserializer.class);
        consumerProps.put(ErrorHandlingDeserializer.VALUE_DESERIALIZER_CLASS, JsonDeserializer.class);
        consumerProps.put(JsonDeserializer.TRUSTED_PACKAGES, "com.finflow.*,java.util,java.lang");
        consumerProps.put(JsonDeserializer.USE_TYPE_INFO_HEADERS, true);

        DefaultKafkaConsumerFactory<String, TransactionProcessedEvent> cf = new DefaultKafkaConsumerFactory<>(consumerProps);
        testProcessedEventConsumer = cf.createConsumer();
        testProcessedEventConsumer.subscribe(Collections.singletonList(transactionsProcessedTopic));
    }

    @AfterEach
    void tearDown() {
        if (testProcessedEventConsumer != null) {
            testProcessedEventConsumer.close();
        }
    }

    @Test
    @DisplayName("Valid Transaction: Consumed -> Validated -> Persisted to Postgres -> Processed Event Emitted")
    void testProcessValidTransaction_Success() {
        UUID txId = UUID.randomUUID();
        String accountId = "ACC-OK-" + UUID.randomUUID().toString().substring(0, 8);
        BigDecimal amount = new BigDecimal("450.00");
        Instant now = Instant.now().truncatedTo(ChronoUnit.MICROS);

        TransactionCreatedEvent event = new TransactionCreatedEvent(
                txId,
                accountId,
                amount,
                "USD",
                TransactionType.CREDIT,
                now,
                TransactionStatus.PENDING
        );

        // Publish to transactions.created
        kafkaTemplate.send(transactionsCreatedTopic, accountId, event);

        // Verify PostgreSQL persistence
        await().atMost(10, TimeUnit.SECONDS).pollInterval(Duration.ofMillis(200)).untilAsserted(() -> {
            Optional<LedgerEntry> entryOpt = ledgerRepository.findById(txId);
            assertThat(entryOpt).isPresent();
            LedgerEntry entry = entryOpt.get();
            assertThat(entry.getAccountId()).isEqualTo(accountId);
            assertThat(entry.getAmount()).isEqualByComparingTo(amount);
            assertThat(entry.getCurrency()).isEqualTo("USD");
            assertThat(entry.getType()).isEqualTo(TransactionType.CREDIT);
            assertThat(entry.getStatus()).isEqualTo(TransactionStatus.PROCESSED);
            assertThat(entry.getRejectionReason()).isNull();
            assertThat(entry.getCreatedAt()).isEqualTo(now);
            assertThat(entry.getProcessedAt()).isNotNull();
        });

        // Verify Kafka output event on transactions.processed
        await().atMost(10, TimeUnit.SECONDS).pollInterval(Duration.ofMillis(200)).untilAsserted(() -> {
            ConsumerRecords<String, TransactionProcessedEvent> records = testProcessedEventConsumer.poll(Duration.ofMillis(200));
            boolean found = false;
            for (ConsumerRecord<String, TransactionProcessedEvent> record : records) {
                if (record.value() != null && txId.equals(record.value().id())) {
                    assertThat(record.value().status()).isEqualTo(TransactionStatus.PROCESSED);
                    assertThat(record.value().rejectionReason()).isNull();
                    assertThat(record.value().accountId()).isEqualTo(accountId);
                    found = true;
                    break;
                }
            }
            assertThat(found).isTrue();
        });
    }

    @Test
    @DisplayName("Negative Amount Transaction: Rejected with INVALID_AMOUNT_NEGATIVE_OR_ZERO")
    void testProcessNegativeAmountTransaction_Rejected() {
        UUID txId = UUID.randomUUID();
        String accountId = "ACC-NEG-" + UUID.randomUUID().toString().substring(0, 8);
        BigDecimal negativeAmount = new BigDecimal("-75.50");

        TransactionCreatedEvent event = new TransactionCreatedEvent(
                txId,
                accountId,
                negativeAmount,
                "USD",
                TransactionType.DEBIT,
                Instant.now(),
                TransactionStatus.PENDING
        );

        kafkaTemplate.send(transactionsCreatedTopic, accountId, event);

        // Verify persistence with REJECTED status
        await().atMost(10, TimeUnit.SECONDS).pollInterval(Duration.ofMillis(200)).untilAsserted(() -> {
            Optional<LedgerEntry> entryOpt = ledgerRepository.findById(txId);
            assertThat(entryOpt).isPresent();
            LedgerEntry entry = entryOpt.get();
            assertThat(entry.getStatus()).isEqualTo(TransactionStatus.REJECTED);
            assertThat(entry.getRejectionReason()).isEqualTo(RejectionReason.INVALID_AMOUNT_NEGATIVE_OR_ZERO.getDescription());
        });

        // Verify processed event
        await().atMost(10, TimeUnit.SECONDS).pollInterval(Duration.ofMillis(200)).untilAsserted(() -> {
            ConsumerRecords<String, TransactionProcessedEvent> records = testProcessedEventConsumer.poll(Duration.ofMillis(200));
            boolean found = false;
            for (ConsumerRecord<String, TransactionProcessedEvent> record : records) {
                if (record.value() != null && txId.equals(record.value().id())) {
                    assertThat(record.value().status()).isEqualTo(TransactionStatus.REJECTED);
                    assertThat(record.value().rejectionReason()).isEqualTo(RejectionReason.INVALID_AMOUNT_NEGATIVE_OR_ZERO.getDescription());
                    found = true;
                    break;
                }
            }
            assertThat(found).isTrue();
        });
    }

    @Test
    @DisplayName("Zero Amount Transaction: Rejected with INVALID_AMOUNT_NEGATIVE_OR_ZERO")
    void testProcessZeroAmountTransaction_Rejected() {
        UUID txId = UUID.randomUUID();
        String accountId = "ACC-ZERO-" + UUID.randomUUID().toString().substring(0, 8);

        TransactionCreatedEvent event = new TransactionCreatedEvent(
                txId,
                accountId,
                BigDecimal.ZERO,
                "USD",
                TransactionType.DEBIT,
                Instant.now(),
                TransactionStatus.PENDING
        );

        kafkaTemplate.send(transactionsCreatedTopic, accountId, event);

        await().atMost(10, TimeUnit.SECONDS).pollInterval(Duration.ofMillis(200)).untilAsserted(() -> {
            Optional<LedgerEntry> entryOpt = ledgerRepository.findById(txId);
            assertThat(entryOpt).isPresent();
            assertThat(entryOpt.get().getStatus()).isEqualTo(TransactionStatus.REJECTED);
            assertThat(entryOpt.get().getRejectionReason()).isEqualTo(RejectionReason.INVALID_AMOUNT_NEGATIVE_OR_ZERO.getDescription());
        });
    }

    @Test
    @DisplayName("Exceeds Max Amount Transaction (> 10000.00): Rejected with EXCEEDS_MAX_AMOUNT_LIMIT")
    void testProcessExceedsMaxAmountTransaction_Rejected() {
        UUID txId = UUID.randomUUID();
        String accountId = "ACC-MAX-" + UUID.randomUUID().toString().substring(0, 8);
        BigDecimal hugeAmount = new BigDecimal("15000.00");

        TransactionCreatedEvent event = new TransactionCreatedEvent(
                txId,
                accountId,
                hugeAmount,
                "USD",
                TransactionType.DEBIT,
                Instant.now(),
                TransactionStatus.PENDING
        );

        kafkaTemplate.send(transactionsCreatedTopic, accountId, event);

        await().atMost(10, TimeUnit.SECONDS).pollInterval(Duration.ofMillis(200)).untilAsserted(() -> {
            Optional<LedgerEntry> entryOpt = ledgerRepository.findById(txId);
            assertThat(entryOpt).isPresent();
            assertThat(entryOpt.get().getStatus()).isEqualTo(TransactionStatus.REJECTED);
            assertThat(entryOpt.get().getRejectionReason()).isEqualTo(RejectionReason.EXCEEDS_MAX_AMOUNT_LIMIT.getDescription());
        });

        await().atMost(10, TimeUnit.SECONDS).pollInterval(Duration.ofMillis(200)).untilAsserted(() -> {
            ConsumerRecords<String, TransactionProcessedEvent> records = testProcessedEventConsumer.poll(Duration.ofMillis(200));
            boolean found = false;
            for (ConsumerRecord<String, TransactionProcessedEvent> record : records) {
                if (record.value() != null && txId.equals(record.value().id())) {
                    assertThat(record.value().status()).isEqualTo(TransactionStatus.REJECTED);
                    assertThat(record.value().rejectionReason()).isEqualTo(RejectionReason.EXCEEDS_MAX_AMOUNT_LIMIT.getDescription());
                    found = true;
                    break;
                }
            }
            assertThat(found).isTrue();
        });
    }

    @Test
    @DisplayName("Rate Limit Exceeded: 6th transaction within 60s window rejected with RATE_LIMIT_EXCEEDED")
    void testRateLimitExceeded_SlidingWindow() {
        String accountId = "ACC-RATE-" + UUID.randomUUID().toString().substring(0, 8);
        Instant baseTime = Instant.now();

        // Send 5 valid transactions (1 through 5)
        for (int i = 1; i <= 5; i++) {
            UUID txId = UUID.randomUUID();
            TransactionCreatedEvent event = new TransactionCreatedEvent(
                    txId,
                    accountId,
                    new BigDecimal("100.00"),
                    "USD",
                    TransactionType.DEBIT,
                    baseTime.plusSeconds(i),
                    TransactionStatus.PENDING
            );
            kafkaTemplate.send(transactionsCreatedTopic, accountId, event);
        }

        // Wait until all 5 are processed successfully
        await().atMost(10, TimeUnit.SECONDS).pollInterval(Duration.ofMillis(200)).untilAsserted(() -> {
            assertThat(ledgerRepository.findByAccountId(accountId)).hasSize(5);
            assertThat(ledgerRepository.findByAccountId(accountId))
                    .allMatch(entry -> entry.getStatus() == TransactionStatus.PROCESSED);
        });

        // Send 6th transaction for same account within the 60s window
        UUID txId6 = UUID.randomUUID();
        TransactionCreatedEvent event6 = new TransactionCreatedEvent(
                txId6,
                accountId,
                new BigDecimal("100.00"),
                "USD",
                TransactionType.DEBIT,
                baseTime.plusSeconds(6),
                TransactionStatus.PENDING
        );
        kafkaTemplate.send(transactionsCreatedTopic, accountId, event6);

        // Verify 6th transaction is persisted as REJECTED due to RATE_LIMIT_EXCEEDED
        await().atMost(10, TimeUnit.SECONDS).pollInterval(Duration.ofMillis(200)).untilAsserted(() -> {
            Optional<LedgerEntry> entry6Opt = ledgerRepository.findById(txId6);
            assertThat(entry6Opt).isPresent();
            assertThat(entry6Opt.get().getStatus()).isEqualTo(TransactionStatus.REJECTED);
            assertThat(entry6Opt.get().getRejectionReason()).isEqualTo(RejectionReason.RATE_LIMIT_EXCEEDED.getDescription());
        });

        // Verify 6th Kafka processed event has status REJECTED
        await().atMost(10, TimeUnit.SECONDS).pollInterval(Duration.ofMillis(200)).untilAsserted(() -> {
            ConsumerRecords<String, TransactionProcessedEvent> records = testProcessedEventConsumer.poll(Duration.ofMillis(200));
            boolean found = false;
            for (ConsumerRecord<String, TransactionProcessedEvent> record : records) {
                if (record.value() != null && txId6.equals(record.value().id())) {
                    assertThat(record.value().status()).isEqualTo(TransactionStatus.REJECTED);
                    assertThat(record.value().rejectionReason()).isEqualTo(RejectionReason.RATE_LIMIT_EXCEEDED.getDescription());
                    found = true;
                    break;
                }
            }
            assertThat(found).isTrue();
        });
    }

    @Test
    @DisplayName("Duplicate Transaction ID: Second event rejected with DUPLICATE_TRANSACTION_ID")
    void testDuplicateTransaction_Rejected() {
        UUID txId = UUID.randomUUID();
        String accountId = "ACC-DUP-" + UUID.randomUUID().toString().substring(0, 8);

        TransactionCreatedEvent event1 = new TransactionCreatedEvent(
                txId,
                accountId,
                new BigDecimal("300.00"),
                "USD",
                TransactionType.DEBIT,
                Instant.now(),
                TransactionStatus.PENDING
        );

        kafkaTemplate.send(transactionsCreatedTopic, accountId, event1);

        // Wait for first to be processed
        await().atMost(10, TimeUnit.SECONDS).pollInterval(Duration.ofMillis(200)).untilAsserted(() -> {
            Optional<LedgerEntry> entryOpt = ledgerRepository.findById(txId);
            assertThat(entryOpt).isPresent();
            assertThat(entryOpt.get().getStatus()).isEqualTo(TransactionStatus.PROCESSED);
        });

        // Send duplicate transaction event with same ID
        TransactionCreatedEvent duplicateEvent = new TransactionCreatedEvent(
                txId,
                accountId,
                new BigDecimal("300.00"),
                "USD",
                TransactionType.DEBIT,
                Instant.now(),
                TransactionStatus.PENDING
        );
        kafkaTemplate.send(transactionsCreatedTopic, accountId, duplicateEvent);

        // Verify processed event for duplicate is REJECTED
        await().atMost(10, TimeUnit.SECONDS).pollInterval(Duration.ofMillis(200)).untilAsserted(() -> {
            ConsumerRecords<String, TransactionProcessedEvent> records = testProcessedEventConsumer.poll(Duration.ofMillis(200));
            boolean foundDuplicateRejection = false;
            for (ConsumerRecord<String, TransactionProcessedEvent> record : records) {
                if (record.value() != null && txId.equals(record.value().id())
                        && record.value().status() == TransactionStatus.REJECTED) {
                    assertThat(record.value().rejectionReason()).isEqualTo(RejectionReason.DUPLICATE_TRANSACTION_ID.getDescription());
                    foundDuplicateRejection = true;
                    break;
                }
            }
            assertThat(foundDuplicateRejection).isTrue();
        });
    }
}
