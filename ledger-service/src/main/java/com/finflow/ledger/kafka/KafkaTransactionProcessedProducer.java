package com.finflow.ledger.kafka;

import com.finflow.common.events.TransactionProcessedEvent;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.kafka.support.SendResult;
import org.springframework.stereotype.Component;

import java.util.Objects;
import java.util.concurrent.CompletableFuture;

@Component
public class KafkaTransactionProcessedProducer implements TransactionProcessedProducer {

    private static final Logger log = LoggerFactory.getLogger(KafkaTransactionProcessedProducer.class);

    private final KafkaTemplate<String, Object> kafkaTemplate;
    private final String topic;

    public KafkaTransactionProcessedProducer(
            KafkaTemplate<String, Object> kafkaTemplate,
            @Value("${finflow.kafka.topics.transactions-processed:transactions.processed}") String topic
    ) {
        this.kafkaTemplate = Objects.requireNonNull(kafkaTemplate, "kafkaTemplate must not be null");
        this.topic = Objects.requireNonNull(topic, "topic must not be null");
    }

    @Override
    public CompletableFuture<SendResult<String, Object>> publishTransactionProcessed(TransactionProcessedEvent event) {
        Objects.requireNonNull(event, "event must not be null");
        String key = event.accountId();

        log.info("Publishing TransactionProcessedEvent to topic [{}] with key [{}], transactionId: [{}], status: [{}]",
                topic, key, event.id(), event.status());

        CompletableFuture<SendResult<String, Object>> future = kafkaTemplate.send(topic, key, event);

        future.whenComplete((result, ex) -> {
            if (ex != null) {
                log.error("Failed to publish TransactionProcessedEvent for transaction [{}] to topic [{}]: {}",
                        event.id(), topic, ex.getMessage(), ex);
            } else {
                log.info("Successfully published TransactionProcessedEvent for transaction [{}] to partition [{}] at offset [{}]",
                        event.id(),
                        result.getRecordMetadata().partition(),
                        result.getRecordMetadata().offset());
            }
        });

        return future;
    }

    @Override
    public String getTopic() {
        return topic;
    }
}
