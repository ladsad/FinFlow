package com.finflow.ledger.kafka;

import com.finflow.common.events.TransactionCreatedEvent;
import com.finflow.ledger.service.LedgerService;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.kafka.annotation.KafkaListener;
import org.springframework.stereotype.Component;

import java.util.Objects;

@Component
public class TransactionCreatedConsumer {

    private static final Logger log = LoggerFactory.getLogger(TransactionCreatedConsumer.class);

    private final LedgerService ledgerService;

    public TransactionCreatedConsumer(LedgerService ledgerService) {
        this.ledgerService = Objects.requireNonNull(ledgerService, "ledgerService must not be null");
    }

    @KafkaListener(
            topics = "${finflow.kafka.topics.transactions-created:transactions.created}",
            groupId = "${spring.kafka.consumer.group-id:ledger-service-group}",
            containerFactory = "kafkaListenerContainerFactory"
    )
    public void consumeTransactionCreated(TransactionCreatedEvent event) {
        if (event == null) {
            log.warn("Received null TransactionCreatedEvent, ignoring");
            return;
        }

        log.info("Received TransactionCreatedEvent for transaction [{}], account [{}], amount [{}]",
                event.id(), event.accountId(), event.amount());

        try {
            ledgerService.processTransaction(event);
        } catch (Exception ex) {
            log.error("Error processing TransactionCreatedEvent for transaction [{}]: {}",
                    event.id(), ex.getMessage(), ex);
            throw ex;
        }
    }
}
