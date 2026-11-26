package com.finflow.ledger.service;

import com.fasterxml.jackson.core.JsonProcessingException;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.finflow.common.events.TransactionCreatedEvent;
import com.finflow.common.events.TransactionProcessedEvent;
import com.finflow.ledger.entity.LedgerEntry;
import com.finflow.ledger.entity.OutboxEvent;
import com.finflow.ledger.entity.OutboxStatus;
import com.finflow.ledger.repository.LedgerRepository;
import com.finflow.ledger.repository.OutboxEventRepository;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.stereotype.Service;
import org.springframework.transaction.annotation.Transactional;

import java.time.Instant;
import java.util.Objects;
import java.util.UUID;

@Service
public class LedgerServiceImpl implements LedgerService {

    private static final Logger log = LoggerFactory.getLogger(LedgerServiceImpl.class);

    private final ValidationEngine validationEngine;
    private final LedgerRepository ledgerRepository;
    private final OutboxEventRepository outboxEventRepository;
    private final ObjectMapper objectMapper;
    private final String processedTopic;

    public LedgerServiceImpl(
            ValidationEngine validationEngine,
            LedgerRepository ledgerRepository,
            OutboxEventRepository outboxEventRepository,
            ObjectMapper objectMapper,
            @Value("${finflow.kafka.topics.transactions-processed:transactions.processed}") String processedTopic
    ) {
        this.validationEngine = Objects.requireNonNull(validationEngine, "validationEngine must not be null");
        this.ledgerRepository = Objects.requireNonNull(ledgerRepository, "ledgerRepository must not be null");
        this.outboxEventRepository = Objects.requireNonNull(outboxEventRepository, "outboxEventRepository must not be null");
        this.objectMapper = Objects.requireNonNull(objectMapper, "objectMapper must not be null");
        this.processedTopic = Objects.requireNonNull(processedTopic, "processedTopic must not be null");
    }

    @Override
    @Transactional
    public TransactionProcessedEvent processTransaction(TransactionCreatedEvent event) {
        Objects.requireNonNull(event, "event must not be null");
        log.info("Processing transaction [{}] for account [{}] amount [{}]",
                event.id(), event.accountId(), event.amount());

        Instant processedAt = Instant.now();
        ValidationResult validationResult = validationEngine.validate(event);

        LedgerEntry entry = LedgerEntry.builder()
                .id(event.id())
                .accountId(event.accountId())
                .amount(event.amount())
                .currency(event.currency())
                .type(event.type())
                .status(validationResult.status())
                .rejectionReason(validationResult.rejectionReason())
                .createdAt(event.timestamp())
                .processedAt(processedAt)
                .build();

        ledgerRepository.save(entry);
        log.info("Persisted ledger entry [{}] with status [{}] (rejectionReason: [{}])",
                entry.getId(), entry.getStatus(), entry.getRejectionReason());

        TransactionProcessedEvent processedEvent = TransactionProcessedEvent.fromCreated(
                event,
                validationResult.status(),
                validationResult.rejectionReason(),
                processedAt
        );

        String payload;
        try {
            payload = objectMapper.writeValueAsString(processedEvent);
        } catch (JsonProcessingException e) {
            throw new IllegalStateException("Failed to serialize TransactionProcessedEvent for transaction " + event.id(), e);
        }

        OutboxEvent outboxEvent = OutboxEvent.builder()
                .id(UUID.randomUUID())
                .aggregateId(event.id())
                .partitionKey(event.accountId())
                .topic(processedTopic)
                .eventType(TransactionProcessedEvent.class.getName())
                .payload(payload)
                .status(OutboxStatus.PENDING)
                .retryCount(0)
                .createdAt(processedAt)
                .build();

        outboxEventRepository.save(outboxEvent);
        return processedEvent;
    }
}
