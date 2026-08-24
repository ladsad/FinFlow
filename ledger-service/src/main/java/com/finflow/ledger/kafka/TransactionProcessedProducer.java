package com.finflow.ledger.kafka;

import com.finflow.common.events.TransactionProcessedEvent;
import org.springframework.kafka.support.SendResult;

import java.util.concurrent.CompletableFuture;

public interface TransactionProcessedProducer {

    CompletableFuture<SendResult<String, Object>> publishTransactionProcessed(TransactionProcessedEvent event);

    String getTopic();
}
