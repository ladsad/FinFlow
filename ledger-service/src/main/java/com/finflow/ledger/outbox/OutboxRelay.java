package com.finflow.ledger.outbox;

import com.finflow.ledger.entity.OutboxEvent;
import com.finflow.ledger.repository.OutboxEventRepository;
import org.apache.kafka.clients.producer.ProducerRecord;
import org.apache.kafka.common.errors.InvalidTopicException;
import org.apache.kafka.common.errors.RecordTooLargeException;
import org.apache.kafka.common.errors.SerializationException;
import org.apache.kafka.common.header.internals.RecordHeader;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.beans.factory.annotation.Qualifier;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.kafka.support.SendResult;
import org.springframework.kafka.support.mapping.AbstractJavaTypeMapper;
import org.springframework.scheduling.annotation.Scheduled;
import org.springframework.stereotype.Component;
import org.springframework.transaction.support.TransactionTemplate;

import java.nio.charset.StandardCharsets;
import java.time.Instant;
import java.util.ArrayList;
import java.util.List;
import java.util.Objects;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;

@Component
public class OutboxRelay {

    private static final Logger log = LoggerFactory.getLogger(OutboxRelay.class);

    private final OutboxEventRepository outboxEventRepository;
    private final KafkaTemplate<String, String> outboxKafkaTemplate;
    private final TransactionTemplate transactionTemplate;
    private final int batchSize;
    private final long sendTimeoutMs;
    private final int maxBatchesPerPoll;

    public OutboxRelay(
            OutboxEventRepository outboxEventRepository,
            @Qualifier("outboxKafkaTemplate") KafkaTemplate<String, String> outboxKafkaTemplate,
            TransactionTemplate transactionTemplate,
            @Value("${finflow.outbox.batch-size:100}") int batchSize,
            @Value("${finflow.outbox.send-timeout-ms:5000}") long sendTimeoutMs,
            @Value("${finflow.outbox.max-batches-per-poll:10}") int maxBatchesPerPoll
    ) {
        this.outboxEventRepository = Objects.requireNonNull(outboxEventRepository, "outboxEventRepository must not be null");
        this.outboxKafkaTemplate = Objects.requireNonNull(outboxKafkaTemplate, "outboxKafkaTemplate must not be null");
        this.transactionTemplate = Objects.requireNonNull(transactionTemplate, "transactionTemplate must not be null");
        this.batchSize = batchSize;
        this.sendTimeoutMs = sendTimeoutMs;
        this.maxBatchesPerPoll = maxBatchesPerPoll;
    }

    @Scheduled(fixedDelayString = "${finflow.outbox.poll-interval-ms:100}")
    public void pollAndPublish() {
        for (int i = 0; i < maxBatchesPerPoll; i++) {
            int processed = publishBatch();
            if (processed < batchSize) {
                break;
            }
        }
    }

    int publishBatch() {
        Integer result = transactionTemplate.execute(status -> {
            List<OutboxEvent> pending = outboxEventRepository.findPendingForUpdateSkipLocked(batchSize);
            if (pending.isEmpty()) {
                return 0;
            }

            List<InFlightEvent> inFlight = new ArrayList<>(pending.size());
            boolean brokerUnavailable = false;

            for (OutboxEvent event : pending) {
                ProducerRecord<String, String> record = toProducerRecord(event);
                try {
                    CompletableFuture<SendResult<String, String>> future = outboxKafkaTemplate.send(record);
                    inFlight.add(new InFlightEvent(event, future));
                    if (future.isCompletedExceptionally() && !isNonRetriable(extractCompletionException(future))) {
                        brokerUnavailable = true;
                        break;
                    }
                } catch (Exception ex) {
                    if (isNonRetriable(ex)) {
                        log.error("Non-retriable outbox send failure for event [{}], marking FAILED: {}",
                                event.getId(), extractMessage(ex), ex);
                        event.markFailed(extractMessage(ex));
                    } else {
                        log.warn("Transient outbox send failure for event [{}], keeping PENDING: {}",
                                event.getId(), extractMessage(ex));
                        event.recordTransientFailure(extractMessage(ex));
                        brokerUnavailable = true;
                        break;
                    }
                }
            }

            for (InFlightEvent item : inFlight) {
                OutboxEvent event = item.event();
                try {
                    item.future().get(sendTimeoutMs, TimeUnit.MILLISECONDS);
                    event.markSent(Instant.now());
                } catch (InterruptedException ex) {
                    Thread.currentThread().interrupt();
                    log.warn("Interrupted awaiting Kafka ack for outbox event [{}], keeping PENDING", event.getId());
                    event.recordTransientFailure("Interrupted while awaiting Kafka ack");
                    brokerUnavailable = true;
                    break;
                } catch (TimeoutException ex) {
                    log.warn("Timed out awaiting Kafka ack for outbox event [{}], keeping PENDING", event.getId());
                    event.recordTransientFailure(extractMessage(ex));
                    brokerUnavailable = true;
                    break;
                } catch (ExecutionException ex) {
                    Throwable cause = ex.getCause() != null ? ex.getCause() : ex;
                    if (isNonRetriable(cause)) {
                        log.error("Non-retriable Kafka ack failure for outbox event [{}], marking FAILED: {}",
                                event.getId(), extractMessage(cause), cause);
                        event.markFailed(extractMessage(cause));
                    } else {
                        log.warn("Transient Kafka ack failure for outbox event [{}], keeping PENDING: {}",
                                event.getId(), extractMessage(cause));
                        event.recordTransientFailure(extractMessage(cause));
                        brokerUnavailable = true;
                        break;
                    }
                }
            }

            outboxEventRepository.saveAll(pending);
            return brokerUnavailable ? 0 : pending.size();
        });
        return result != null ? result : 0;
    }

    private ProducerRecord<String, String> toProducerRecord(OutboxEvent event) {
        ProducerRecord<String, String> record = new ProducerRecord<>(
                event.getTopic(),
                null,
                event.getPartitionKey(),
                event.getPayload()
        );
        record.headers().add(new RecordHeader(
                AbstractJavaTypeMapper.DEFAULT_CLASSID_FIELD_NAME,
                event.getEventType().getBytes(StandardCharsets.UTF_8)
        ));
        return record;
    }

    private static boolean isNonRetriable(Throwable throwable) {
        Throwable current = throwable;
        while (current != null) {
            if (current instanceof SerializationException
                    || current instanceof RecordTooLargeException
                    || current instanceof InvalidTopicException) {
                return true;
            }
            current = current.getCause();
        }
        return false;
    }

    private static String extractMessage(Throwable throwable) {
        String msg = throwable.getMessage();
        return (msg != null && !msg.isBlank()) ? msg : throwable.getClass().getSimpleName();
    }

    private static Throwable extractCompletionException(CompletableFuture<?> future) {
        try {
            future.getNow(null);
            return null;
        } catch (Exception ex) {
            return ex.getCause() != null ? ex.getCause() : ex;
        }
    }

    private record InFlightEvent(OutboxEvent event, CompletableFuture<SendResult<String, String>> future) {
    }
}