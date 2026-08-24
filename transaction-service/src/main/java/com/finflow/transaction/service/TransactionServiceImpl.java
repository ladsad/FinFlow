package com.finflow.transaction.service;

import com.finflow.common.dto.TransactionRequest;
import com.finflow.common.dto.TransactionResponse;
import com.finflow.common.events.TransactionCreatedEvent;
import com.finflow.common.events.TransactionProcessedEvent;
import com.finflow.transaction.exception.DuplicateTransactionException;
import com.finflow.transaction.exception.TransactionNotFoundException;
import com.finflow.transaction.kafka.TransactionProducer;
import com.finflow.transaction.repository.TransactionRecord;
import com.finflow.transaction.repository.TransactionRepository;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.stereotype.Service;

import java.util.Objects;
import java.util.Optional;
import java.util.UUID;

@Service
public class TransactionServiceImpl implements TransactionService {

    private static final Logger log = LoggerFactory.getLogger(TransactionServiceImpl.class);

    private final TransactionRepository transactionRepository;
    private final TransactionProducer transactionProducer;

    public TransactionServiceImpl(TransactionRepository transactionRepository, TransactionProducer transactionProducer) {
        this.transactionRepository = Objects.requireNonNull(transactionRepository, "transactionRepository must not be null");
        this.transactionProducer = Objects.requireNonNull(transactionProducer, "transactionProducer must not be null");
    }

    @Override
    public TransactionResponse ingestTransaction(TransactionRequest request) {
        Objects.requireNonNull(request, "request must not be null");
        UUID transactionId = request.getId();

        if (transactionRepository.existsById(transactionId)) {
            log.warn("Ingestion rejected: Transaction ID [{}] already exists in local store", transactionId);
            throw new DuplicateTransactionException(transactionId);
        }

        TransactionRecord record = TransactionRecord.fromRequest(request);
        transactionRepository.save(record);
        log.info("Saved transaction [{}] with status PENDING for account [{}] in local store",
                transactionId, request.getAccountId());

        TransactionCreatedEvent event = TransactionCreatedEvent.fromRequest(request);
        transactionProducer.publishTransactionCreated(event);

        return record.toResponse();
    }

    @Override
    public TransactionResponse getTransaction(UUID id) {
        Objects.requireNonNull(id, "transactionId must not be null");
        return transactionRepository.findById(id)
                .map(TransactionRecord::toResponse)
                .orElseThrow(() -> new TransactionNotFoundException(id));
    }

    @Override
    public void updateTransactionStatus(TransactionProcessedEvent event) {
        Objects.requireNonNull(event, "event must not be null");
        UUID transactionId = event.id();

        Optional<TransactionRecord> updated = transactionRepository.updateStatus(
                transactionId,
                event.status(),
                event.rejectionReason(),
                event.processedAt()
        );

        if (updated.isPresent()) {
            log.info("Updated transaction [{}] status to [{}] (reason: [{}]) in local store",
                    transactionId, event.status(), event.rejectionReason());
        } else {
            log.warn("Received TransactionProcessedEvent for unknown transaction [{}] (account: [{}])",
                    transactionId, event.accountId());
        }
    }
}
