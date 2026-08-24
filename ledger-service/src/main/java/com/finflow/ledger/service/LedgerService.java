package com.finflow.ledger.service;

import com.finflow.common.events.TransactionCreatedEvent;
import com.finflow.common.events.TransactionProcessedEvent;

public interface LedgerService {

    TransactionProcessedEvent processTransaction(TransactionCreatedEvent event);
}
