package com.finflow.transaction.kafka;

import com.finflow.common.events.TransactionCreatedEvent;
import org.springframework.kafka.support.SendResult;

import java.util.concurrent.CompletableFuture;

public interface TransactionProducer {

    CompletableFuture<SendResult<String, Object>> publishTransactionCreated(TransactionCreatedEvent event);

    String getTopic();
}
