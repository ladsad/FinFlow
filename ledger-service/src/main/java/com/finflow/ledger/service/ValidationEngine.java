package com.finflow.ledger.service;

import com.finflow.common.events.TransactionCreatedEvent;

public interface ValidationEngine {

    ValidationResult validate(TransactionCreatedEvent event);
}
