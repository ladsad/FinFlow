package com.finflow.ledger.service;

import com.finflow.common.events.TransactionCreatedEvent;
import com.finflow.common.events.TransactionProcessedEvent;
import com.finflow.ledger.entity.LedgerEntry;
import com.finflow.ledger.kafka.TransactionProcessedProducer;
import com.finflow.ledger.repository.LedgerRepository;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.stereotype.Service;
import org.springframework.transaction.annotation.Transactional;

import java.time.Instant;
import java.util.Objects;

@Service
public class LedgerServiceImpl implements LedgerService {

    private static final Logger log = LoggerFactory.getLogger(LedgerServiceImpl.class);

    private final ValidationEngine validationEngine;
    private final LedgerRepository ledgerRepository;
    private final TransactionProcessedProducer transactionProcessedProducer;

    public LedgerServiceImpl(
            ValidationEngine validationEngine,
            LedgerRepository ledgerRepository,
            TransactionProcessedProducer transactionProcessedProducer
    ) {
        this.validationEngine = Objects.requireNonNull(validationEngine, "validationEngine must not be null");
        this.ledgerRepository = Objects.requireNonNull(ledgerRepository, "ledgerRepository must not be null");
        this.transactionProcessedProducer = Objects.requireNonNull(transactionProcessedProducer, "transactionProcessedProducer must not be null");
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

        transactionProcessedProducer.publishTransactionProcessed(processedEvent);
        return processedEvent;
    }
}
