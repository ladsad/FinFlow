package com.finflow.transaction.kafka;

import com.finflow.common.events.TransactionProcessedEvent;
import com.finflow.transaction.service.TransactionService;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.kafka.annotation.KafkaListener;
import org.springframework.stereotype.Component;

import java.util.Objects;

@Component
public class TransactionProcessedConsumer {

    private static final Logger log = LoggerFactory.getLogger(TransactionProcessedConsumer.class);

    private final TransactionService transactionService;

    public TransactionProcessedConsumer(TransactionService transactionService) {
        this.transactionService = Objects.requireNonNull(transactionService, "transactionService must not be null");
    }

    @KafkaListener(
            topics = "${finflow.kafka.topics.transactions-processed:transactions.processed}",
            groupId = "${spring.kafka.consumer.group-id:transaction-service-group}",
            containerFactory = "kafkaListenerContainerFactory"
    )
    public void consumeTransactionProcessed(TransactionProcessedEvent event) {
        if (event == null) {
            log.warn("Received null TransactionProcessedEvent, ignoring");
            return;
        }

        log.info("Received TransactionProcessedEvent for transaction [{}], account [{}], status [{}]",
                event.id(), event.accountId(), event.status());

        try {
            transactionService.updateTransactionStatus(event);
        } catch (Exception ex) {
            log.error("Error processing TransactionProcessedEvent for transaction [{}]: {}",
                    event.id(), ex.getMessage(), ex);
            throw ex;
        }
    }
}
