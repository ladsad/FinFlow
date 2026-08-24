package com.finflow.transaction.service;

import com.finflow.common.dto.TransactionRequest;
import com.finflow.common.dto.TransactionResponse;
import com.finflow.common.events.TransactionProcessedEvent;

import java.util.UUID;

public interface TransactionService {

    TransactionResponse ingestTransaction(TransactionRequest request);

    TransactionResponse getTransaction(UUID id);

    void updateTransactionStatus(TransactionProcessedEvent event);
}
