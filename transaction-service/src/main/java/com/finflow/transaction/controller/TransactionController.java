package com.finflow.transaction.controller;

import com.finflow.common.dto.TransactionRequest;
import com.finflow.common.dto.TransactionResponse;
import com.finflow.transaction.service.TransactionService;
import jakarta.validation.Valid;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.http.HttpStatus;
import org.springframework.http.MediaType;
import org.springframework.http.ResponseEntity;
import org.springframework.validation.annotation.Validated;
import org.springframework.web.bind.annotation.GetMapping;
import org.springframework.web.bind.annotation.PathVariable;
import org.springframework.web.bind.annotation.PostMapping;
import org.springframework.web.bind.annotation.RequestBody;
import org.springframework.web.bind.annotation.RequestMapping;
import org.springframework.web.bind.annotation.RestController;

import java.util.Objects;
import java.util.UUID;

@RestController
@RequestMapping("/transactions")
@Validated
public class TransactionController {

    private static final Logger log = LoggerFactory.getLogger(TransactionController.class);

    private final TransactionService transactionService;

    public TransactionController(TransactionService transactionService) {
        this.transactionService = Objects.requireNonNull(transactionService, "transactionService must not be null");
    }

    @PostMapping(consumes = MediaType.APPLICATION_JSON_VALUE, produces = MediaType.APPLICATION_JSON_VALUE)
    public ResponseEntity<TransactionResponse> ingestTransaction(@Valid @RequestBody TransactionRequest request) {
        log.info("Received transaction ingestion request: id=[{}], accountId=[{}], amount=[{}], currency=[{}]",
                request.getId(), request.getAccountId(), request.getAmount(), request.getCurrency());

        TransactionResponse response = transactionService.ingestTransaction(request);
        return ResponseEntity.status(HttpStatus.ACCEPTED).body(response);
    }

    @GetMapping(value = "/{id}", produces = MediaType.APPLICATION_JSON_VALUE)
    public ResponseEntity<TransactionResponse> getTransaction(@PathVariable("id") UUID id) {
        log.info("Fetching transaction status for ID: [{}]", id);
        TransactionResponse response = transactionService.getTransaction(id);
        return ResponseEntity.ok(response);
    }
}
