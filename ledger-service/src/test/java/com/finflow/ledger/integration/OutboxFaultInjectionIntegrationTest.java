package com.finflow.ledger.integration;

import com.finflow.common.enums.TransactionStatus;
import com.finflow.common.enums.TransactionType;
import com.finflow.common.events.TransactionCreatedEvent;
import com.finflow.common.events.TransactionProcessedEvent;
import com.finflow.ledger.entity.LedgerEntry;
import com.finflow.ledger.entity.OutboxEvent;
import com.finflow.ledger.entity.OutboxStatus;
import com.finflow.ledger.ratelimit.SlidingWindowRateLimiter;
import com.finflow.ledger.repository.LedgerRepository;
import com.finflow.ledger.repository.OutboxEventRepository;
import com.finflow.ledger.service.LedgerService;
import com.finflow.ledger.service.ValidationEngine;
import org.apache.kafka.clients.consumer.Consumer;
import org.apache.kafka.clients.consumer.ConsumerConfig;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.clients.consumer.ConsumerRecords;
import org.apache.kafka.clients.consumer.KafkaConsumer;
import org.apache.kafka.clients.producer.KafkaProducer;
import org.apache.kafka.clients.producer.ProducerConfig;
import org.apache.kafka.clients.producer.ProducerRecord;
import org.apache.kafka.common.header.Header;
import org.apache.kafka.common.serialization.ByteArrayDeserializer;
import org.apache.kafka.common.serialization.ByteArraySerializer;
import org.apache.kafka.common.serialization.StringDeserializer;
import org.apache.kafka.common.serialization.StringSerializer;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;
import org.mockito.Mockito;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.boot.test.mock.mockito.SpyBean;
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
import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.time.Instant;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.UUID;
import java.util.concurrent.TimeUnit;

import static org.assertj.core.api.Assertions.assertThat;
import static org.awaitility.Awaitility.await;
import static org.mockito.ArgumentMatchers.argThat;
import static org.mockito.Mockito.doThrow;
import static org.mockito.Mockito.times;
import static org.mockito.Mockito.verify;

@SpringBootTest
@Testcontainers
@DirtiesContext(classMode = DirtiesContext.ClassMode.AFTER_CLASS)
class OutboxFaultInjectionIntegrationTest {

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
        registry.add("finflow.outbox.poll-interval-ms", () -> "200");
        registry.add("finflow.outbox.send-timeout-ms", () -> "2000");
        registry.add("finflow.kafka.dlt.initial-interval-ms", () -> "100");
        registry.add("finflow.kafka.dlt.max-interval-ms", () -> "500");
    }

    @Autowired
    private LedgerService ledgerService;

    @Autowired
    private LedgerRepository ledgerRepository;

    @Autowired
    private OutboxEventRepository outboxEventRepository;

    @Autowired
    private SlidingWindowRateLimiter rateLimiter;

    @Autowired
    private KafkaTemplate<String, Object> kafkaTemplate;

    @SpyBean
    private ValidationEngine validationEngine;

    @Value("${finflow.kafka.topics.transactions-created:transactions.created}")
    private String transactionsCreatedTopic;

    @Value("${finflow.kafka.topics.transactions-created-dlt:transactions.created.DLT}")
    private String transactionsCreatedDltTopic;

    @Value("${finflow.kafka.topics.transactions-processed:transactions.processed}")
    private String transactionsProcessedTopic;

    @BeforeEach
    void setUp() {
        outboxEventRepository.deleteAll();
        ledgerRepository.deleteAll();
        rateLimiter.reset();
        Mockito.reset(validationEngine);
    }

    @Test
    @DisplayName("Broker outage: outbox accumulates PENDING rows and drains to Kafka on recovery")
    void testBrokerOutage_OutboxAccumulatesAndDrainsOnRecovery() {
        List<UUID> txIds = new ArrayList<>();

        kafka.getDockerClient().pauseContainerCmd(kafka.getContainerId()).exec();
        try {
            for (int i = 1; i <= 5; i++) {
                UUID txId = UUID.randomUUID();
                txIds.add(txId);
                TransactionCreatedEvent event = new TransactionCreatedEvent(
                        txId,
                        "ACC-OUTAGE-" + i,
                        new BigDecimal("100.00"),
                        "USD",
                        TransactionType.CREDIT,
                        Instant.now(),
                        TransactionStatus.PENDING
                );
                ledgerService.processTransaction(event);
            }

            for (UUID txId : txIds) {
                assertThat(ledgerRepository.findById(txId)).isPresent();
            }

            await().atMost(8, TimeUnit.SECONDS).pollInterval(Duration.ofMillis(200)).untilAsserted(() -> {
                assertThat(outboxEventRepository.countByStatus(OutboxStatus.PENDING)).isEqualTo(5);
                assertThat(outboxEventRepository.findAll()).anyMatch(e -> e.getRetryCount() >= 1);
            });
        } finally {
            kafka.getDockerClient().unpauseContainerCmd(kafka.getContainerId()).exec();
        }

        await().atMost(30, TimeUnit.SECONDS).pollInterval(Duration.ofMillis(250)).untilAsserted(() -> {
            assertThat(outboxEventRepository.countByStatus(OutboxStatus.PENDING)).isZero();
            assertThat(outboxEventRepository.countByStatus(OutboxStatus.SENT)).isEqualTo(5);
            assertThat(outboxEventRepository.findAll()).allMatch(e -> e.getSentAt() != null);
        });

        try (Consumer<String, TransactionProcessedEvent> processedConsumer = createProcessedEventConsumer()) {
            Map<UUID, TransactionProcessedEvent> received = new HashMap<>();
            await().atMost(15, TimeUnit.SECONDS).pollInterval(Duration.ofMillis(200)).untilAsserted(() -> {
                ConsumerRecords<String, TransactionProcessedEvent> records = processedConsumer.poll(Duration.ofMillis(250));
                for (ConsumerRecord<String, TransactionProcessedEvent> record : records) {
                    if (record.value() != null && txIds.contains(record.value().id())) {
                        received.put(record.value().id(), record.value());
                    }
                }
                assertThat(received.keySet()).containsAll(txIds);
            });

            for (UUID txId : txIds) {
                assertThat(received.get(txId).status()).isEqualTo(TransactionStatus.PROCESSED);
            }
        }
    }

    @Test
    @DisplayName("Poison pill corrupt bytes are routed to DLT without blocking subsequent valid events on same partition")
    void testPoisonPillCorruptBytes_RoutedToDltWithoutBlockingValidEvents() throws Exception {
        byte[] corruptBytes = "{not-valid-json-poison-pill!!!".getBytes(StandardCharsets.UTF_8);
        String accountKey = "ACC-POISON-1";

        try (KafkaProducer<String, byte[]> rawProducer = createByteArrayProducer()) {
            rawProducer.send(new ProducerRecord<>(transactionsCreatedTopic, accountKey, corruptBytes))
                    .get(10, TimeUnit.SECONDS);
        }

        UUID validTxId = UUID.randomUUID();
        TransactionCreatedEvent validEvent = new TransactionCreatedEvent(
                validTxId,
                accountKey,
                new BigDecimal("250.00"),
                "USD",
                TransactionType.CREDIT,
                Instant.now(),
                TransactionStatus.PENDING
        );
        kafkaTemplate.send(transactionsCreatedTopic, accountKey, validEvent).get(10, TimeUnit.SECONDS);

        try (Consumer<String, byte[]> dltConsumer = createDltByteArrayConsumer()) {
            await().atMost(15, TimeUnit.SECONDS).pollInterval(Duration.ofMillis(200)).untilAsserted(() -> {
                ConsumerRecords<String, byte[]> records = dltConsumer.poll(Duration.ofMillis(250));
                boolean found = false;
                for (ConsumerRecord<String, byte[]> record : records) {
                    if (Arrays.equals(record.value(), corruptBytes)) {
                        Header originalTopicHeader = record.headers().lastHeader("kafka_dlt-original-topic");
                        assertThat(originalTopicHeader).isNotNull();
                        assertThat(new String(originalTopicHeader.value(), StandardCharsets.UTF_8))
                                .isEqualTo(transactionsCreatedTopic);
                        found = true;
                        break;
                    }
                }
                assertThat(found).isTrue();
            });
        }

        await().atMost(15, TimeUnit.SECONDS).pollInterval(Duration.ofMillis(200)).untilAsserted(() -> {
            Optional<LedgerEntry> entryOpt = ledgerRepository.findById(validTxId);
            assertThat(entryOpt).isPresent();
            assertThat(entryOpt.get().getStatus()).isEqualTo(TransactionStatus.PROCESSED);

            List<OutboxEvent> outboxEvents = outboxEventRepository.findByAggregateId(validTxId);
            assertThat(outboxEvents).hasSize(1);
            assertThat(outboxEvents.get(0).getStatus()).isEqualTo(OutboxStatus.SENT);
            assertThat(outboxEvents.get(0).getSentAt()).isNotNull();
        });

        try (Consumer<String, TransactionProcessedEvent> processedConsumer = createProcessedEventConsumer()) {
            await().atMost(15, TimeUnit.SECONDS).pollInterval(Duration.ofMillis(200)).untilAsserted(() -> {
                ConsumerRecords<String, TransactionProcessedEvent> records = processedConsumer.poll(Duration.ofMillis(250));
                boolean found = false;
                for (ConsumerRecord<String, TransactionProcessedEvent> record : records) {
                    if (record.value() != null && validTxId.equals(record.value().id())) {
                        assertThat(record.value().status()).isEqualTo(TransactionStatus.PROCESSED);
                        found = true;
                        break;
                    }
                }
                assertThat(found).isTrue();
            });
        }
    }

    @Test
    @DisplayName("Retryable processing failure retries 3 times, rolls back DB, and routes POJO to DLT")
    void testRetryableProcessingFailure_RetriesThreeTimesAndRoutesPojoToDlt() throws Exception {
        String accountId = "ACC-DLT-POJO";
        doThrow(new RuntimeException("Simulated transient failure"))
                .when(validationEngine)
                .validate(argThat(e -> e != null && accountId.equals(e.accountId())));

        UUID txId = UUID.randomUUID();
        TransactionCreatedEvent event = new TransactionCreatedEvent(
                txId,
                accountId,
                new BigDecimal("175.00"),
                "USD",
                TransactionType.DEBIT,
                Instant.now(),
                TransactionStatus.PENDING
        );
        kafkaTemplate.send(transactionsCreatedTopic, accountId, event).get(10, TimeUnit.SECONDS);

        await().atMost(15, TimeUnit.SECONDS).pollInterval(Duration.ofMillis(200)).untilAsserted(() ->
                verify(validationEngine, times(4))
                        .validate(argThat(e -> e != null && accountId.equals(e.accountId())))
        );

        try (Consumer<String, byte[]> dltConsumer = createDltByteArrayConsumer()) {
            await().atMost(15, TimeUnit.SECONDS).pollInterval(Duration.ofMillis(200)).untilAsserted(() -> {
                ConsumerRecords<String, byte[]> records = dltConsumer.poll(Duration.ofMillis(250));
                boolean found = false;
                for (ConsumerRecord<String, byte[]> record : records) {
                    if (record.value() != null) {
                        String body = new String(record.value(), StandardCharsets.UTF_8);
                        if (body.contains(txId.toString()) && body.contains(accountId)) {
                            found = true;
                            break;
                        }
                    }
                }
                assertThat(found).isTrue();
            });
        }

        assertThat(ledgerRepository.findById(txId)).isEmpty();
    }

    private Consumer<String, TransactionProcessedEvent> createProcessedEventConsumer() {
        Map<String, Object> props = new HashMap<>();
        props.put(ConsumerConfig.BOOTSTRAP_SERVERS_CONFIG, kafka.getBootstrapServers());
        props.put(ConsumerConfig.GROUP_ID_CONFIG, "outbox-fault-it-processed-" + UUID.randomUUID());
        props.put(ConsumerConfig.AUTO_OFFSET_RESET_CONFIG, "earliest");
        props.put(ConsumerConfig.KEY_DESERIALIZER_CLASS_CONFIG, ErrorHandlingDeserializer.class);
        props.put(ConsumerConfig.VALUE_DESERIALIZER_CLASS_CONFIG, ErrorHandlingDeserializer.class);
        props.put(ErrorHandlingDeserializer.KEY_DESERIALIZER_CLASS, StringDeserializer.class);
        props.put(ErrorHandlingDeserializer.VALUE_DESERIALIZER_CLASS, JsonDeserializer.class);
        props.put(JsonDeserializer.TRUSTED_PACKAGES, "com.finflow.*,java.util,java.lang");
        props.put(JsonDeserializer.USE_TYPE_INFO_HEADERS, true);

        DefaultKafkaConsumerFactory<String, TransactionProcessedEvent> cf = new DefaultKafkaConsumerFactory<>(props);
        Consumer<String, TransactionProcessedEvent> consumer = cf.createConsumer();
        consumer.subscribe(Collections.singletonList(transactionsProcessedTopic));
        return consumer;
    }

    private Consumer<String, byte[]> createDltByteArrayConsumer() {
        Map<String, Object> props = new HashMap<>();
        props.put(ConsumerConfig.BOOTSTRAP_SERVERS_CONFIG, kafka.getBootstrapServers());
        props.put(ConsumerConfig.GROUP_ID_CONFIG, "outbox-fault-it-dlt-" + UUID.randomUUID());
        props.put(ConsumerConfig.AUTO_OFFSET_RESET_CONFIG, "earliest");
        props.put(ConsumerConfig.KEY_DESERIALIZER_CLASS_CONFIG, StringDeserializer.class);
        props.put(ConsumerConfig.VALUE_DESERIALIZER_CLASS_CONFIG, ByteArrayDeserializer.class);

        KafkaConsumer<String, byte[]> consumer = new KafkaConsumer<>(props);
        consumer.subscribe(Collections.singletonList(transactionsCreatedDltTopic));
        return consumer;
    }

    private KafkaProducer<String, byte[]> createByteArrayProducer() {
        Map<String, Object> props = new HashMap<>();
        props.put(ProducerConfig.BOOTSTRAP_SERVERS_CONFIG, kafka.getBootstrapServers());
        props.put(ProducerConfig.KEY_SERIALIZER_CLASS_CONFIG, StringSerializer.class);
        props.put(ProducerConfig.VALUE_SERIALIZER_CLASS_CONFIG, ByteArraySerializer.class);
        return new KafkaProducer<>(props);
    }
}
