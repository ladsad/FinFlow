package com.finflow.ledger.config;

import com.fasterxml.jackson.databind.ObjectMapper;
import org.apache.kafka.clients.admin.NewTopic;
import org.apache.kafka.clients.consumer.ConsumerConfig;
import org.apache.kafka.clients.producer.ProducerConfig;
import org.apache.kafka.common.TopicPartition;
import org.apache.kafka.common.serialization.ByteArraySerializer;
import org.apache.kafka.common.serialization.Serializer;
import org.apache.kafka.common.serialization.StringDeserializer;
import org.apache.kafka.common.serialization.StringSerializer;
import org.springframework.beans.factory.annotation.Qualifier;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.boot.autoconfigure.kafka.KafkaProperties;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import org.springframework.context.annotation.Primary;
import org.springframework.kafka.annotation.EnableKafka;
import org.springframework.kafka.config.ConcurrentKafkaListenerContainerFactory;
import org.springframework.kafka.config.TopicBuilder;
import org.springframework.kafka.core.ConsumerFactory;
import org.springframework.kafka.core.DefaultKafkaConsumerFactory;
import org.springframework.kafka.core.DefaultKafkaProducerFactory;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.kafka.core.ProducerFactory;
import org.springframework.kafka.listener.CommonErrorHandler;
import org.springframework.kafka.listener.ContainerProperties;
import org.springframework.kafka.listener.DeadLetterPublishingRecoverer;
import org.springframework.kafka.listener.DefaultErrorHandler;
import org.springframework.kafka.support.ExponentialBackOffWithMaxRetries;
import org.springframework.kafka.support.serializer.DelegatingByTypeSerializer;
import org.springframework.kafka.support.serializer.ErrorHandlingDeserializer;
import org.springframework.kafka.support.serializer.JsonDeserializer;
import org.springframework.kafka.support.serializer.JsonSerializer;

import java.util.HashMap;
import java.util.LinkedHashMap;
import java.util.Map;

@Configuration
@EnableKafka
public class KafkaConfig {

    @Value("${finflow.kafka.topics.transactions-created:transactions.created}")
    private String transactionsCreatedTopic;

    @Value("${finflow.kafka.topics.transactions-processed:transactions.processed}")
    private String transactionsProcessedTopic;

    @Value("${finflow.outbox.send-timeout-ms:5000}")
    private int outboxSendTimeoutMs;

    @Value("${finflow.kafka.topics.transactions-created-dlt:transactions.created.DLT}")
    private String transactionsCreatedDltTopic;

    @Value("${finflow.kafka.dlt.max-retries:3}")
    private int dltMaxRetries;

    @Value("${finflow.kafka.dlt.initial-interval-ms:500}")
    private long dltInitialIntervalMs;

    @Value("${finflow.kafka.dlt.multiplier:2.0}")
    private double dltMultiplier;

    @Value("${finflow.kafka.dlt.max-interval-ms:5000}")
    private long dltMaxIntervalMs;

    @Bean
    public NewTopic transactionsCreatedTopic() {
        return TopicBuilder.name(transactionsCreatedTopic)
                .partitions(3)
                .replicas(1)
                .build();
    }

    @Bean
    public NewTopic transactionsProcessedTopic() {
        return TopicBuilder.name(transactionsProcessedTopic)
                .partitions(3)
                .replicas(1)
                .build();
    }

    @Bean
    @Primary
    public ProducerFactory<String, Object> producerFactory(KafkaProperties properties) {
        Map<String, Object> configProps = new HashMap<>(properties.buildProducerProperties(null));
        configProps.put(ProducerConfig.KEY_SERIALIZER_CLASS_CONFIG, StringSerializer.class);
        configProps.put(ProducerConfig.VALUE_SERIALIZER_CLASS_CONFIG, JsonSerializer.class);
        configProps.put(JsonSerializer.ADD_TYPE_INFO_HEADERS, true);
        return new DefaultKafkaProducerFactory<>(configProps);
    }

    @Bean
    @Primary
    public KafkaTemplate<String, Object> kafkaTemplate(ProducerFactory<String, Object> producerFactory) {
        KafkaTemplate<String, Object> template = new KafkaTemplate<>(producerFactory);
        template.setObservationEnabled(true);
        return template;
    }

    @Bean("outboxProducerFactory")
    public ProducerFactory<String, String> outboxProducerFactory(KafkaProperties properties) {
        Map<String, Object> configProps = new HashMap<>(properties.buildProducerProperties(null));
        int requestTimeoutMs = Math.max(1000, outboxSendTimeoutMs / 2);
        configProps.put(ProducerConfig.KEY_SERIALIZER_CLASS_CONFIG, StringSerializer.class);
        configProps.put(ProducerConfig.VALUE_SERIALIZER_CLASS_CONFIG, StringSerializer.class);
        configProps.put(ProducerConfig.ACKS_CONFIG, "all");
        configProps.put(ProducerConfig.ENABLE_IDEMPOTENCE_CONFIG, true);
        configProps.put(ProducerConfig.MAX_BLOCK_MS_CONFIG, outboxSendTimeoutMs);
        configProps.put(ProducerConfig.REQUEST_TIMEOUT_MS_CONFIG, requestTimeoutMs);
        configProps.put(ProducerConfig.DELIVERY_TIMEOUT_MS_CONFIG, Math.max(outboxSendTimeoutMs, requestTimeoutMs + 1000));
        return new DefaultKafkaProducerFactory<>(configProps);
    }

    @Bean("outboxKafkaTemplate")
    public KafkaTemplate<String, String> outboxKafkaTemplate(
            @Qualifier("outboxProducerFactory") ProducerFactory<String, String> outboxProducerFactory) {
        KafkaTemplate<String, String> template = new KafkaTemplate<>(outboxProducerFactory);
        template.setObservationEnabled(false);
        return template;
    }

    @Bean
    public ConsumerFactory<String, Object> consumerFactory(KafkaProperties properties) {
        Map<String, Object> configProps = new HashMap<>(properties.buildConsumerProperties(null));
        configProps.put(ConsumerConfig.ENABLE_AUTO_COMMIT_CONFIG, false);
        configProps.put(ConsumerConfig.KEY_DESERIALIZER_CLASS_CONFIG, ErrorHandlingDeserializer.class);
        configProps.put(ConsumerConfig.VALUE_DESERIALIZER_CLASS_CONFIG, ErrorHandlingDeserializer.class);
        configProps.put(ErrorHandlingDeserializer.KEY_DESERIALIZER_CLASS, StringDeserializer.class);
        configProps.put(ErrorHandlingDeserializer.VALUE_DESERIALIZER_CLASS, JsonDeserializer.class);
        configProps.put(JsonDeserializer.TRUSTED_PACKAGES, "com.finflow.*,java.util,java.lang");
        configProps.put(JsonDeserializer.USE_TYPE_INFO_HEADERS, true);
        return new DefaultKafkaConsumerFactory<>(configProps);
    }

    @Bean
    public ConcurrentKafkaListenerContainerFactory<String, Object> kafkaListenerContainerFactory(
            ConsumerFactory<String, Object> consumerFactory,
            CommonErrorHandler kafkaErrorHandler) {
        ConcurrentKafkaListenerContainerFactory<String, Object> factory =
                new ConcurrentKafkaListenerContainerFactory<>();
        factory.setConsumerFactory(consumerFactory);
        factory.setCommonErrorHandler(kafkaErrorHandler);
        factory.getContainerProperties().setAckMode(ContainerProperties.AckMode.RECORD);
        factory.getContainerProperties().setObservationEnabled(true);
        return factory;
    }

    @Bean
    public NewTopic transactionsCreatedDltTopic() {
        return TopicBuilder.name(transactionsCreatedDltTopic)
                .partitions(3)
                .replicas(1)
                .build();
    }

    @Bean("dltProducerFactory")
    public ProducerFactory<Object, Object> dltProducerFactory(
            KafkaProperties properties,
            ObjectMapper objectMapper) {
        Map<String, Object> configProps = new HashMap<>(properties.buildProducerProperties(null));
        configProps.remove(ProducerConfig.KEY_SERIALIZER_CLASS_CONFIG);
        configProps.remove(ProducerConfig.VALUE_SERIALIZER_CLASS_CONFIG);
        configProps.put(ProducerConfig.ACKS_CONFIG, "all");
        configProps.put(ProducerConfig.ENABLE_IDEMPOTENCE_CONFIG, true);

        JsonSerializer<Object> jsonSerializer = new JsonSerializer<>(objectMapper);
        jsonSerializer.setAddTypeInfo(true);

        Map<Class<?>, Serializer<?>> delegates = new LinkedHashMap<>();
        delegates.put(byte[].class, new ByteArraySerializer());
        delegates.put(String.class, new StringSerializer());
        delegates.put(Object.class, jsonSerializer);

        DelegatingByTypeSerializer keySerializer = new DelegatingByTypeSerializer(delegates, true);
        DelegatingByTypeSerializer valueSerializer = new DelegatingByTypeSerializer(delegates, true);
        return new DefaultKafkaProducerFactory<>(configProps, keySerializer, valueSerializer);
    }

    @Bean("dltKafkaTemplate")
    public KafkaTemplate<Object, Object> dltKafkaTemplate(
            @Qualifier("dltProducerFactory") ProducerFactory<Object, Object> dltProducerFactory) {
        KafkaTemplate<Object, Object> template = new KafkaTemplate<>(dltProducerFactory);
        template.setObservationEnabled(true);
        return template;
    }

    @Bean
    public CommonErrorHandler kafkaErrorHandler(
            @Qualifier("dltKafkaTemplate") KafkaTemplate<Object, Object> dltKafkaTemplate) {
        DeadLetterPublishingRecoverer recoverer = new DeadLetterPublishingRecoverer(
                dltKafkaTemplate,
                (record, ex) -> new TopicPartition(transactionsCreatedDltTopic, record.partition())
        );
        ExponentialBackOffWithMaxRetries backOff = new ExponentialBackOffWithMaxRetries(dltMaxRetries);
        backOff.setInitialInterval(dltInitialIntervalMs);
        backOff.setMultiplier(dltMultiplier);
        backOff.setMaxInterval(dltMaxIntervalMs);

        DefaultErrorHandler errorHandler = new DefaultErrorHandler(recoverer, backOff);
        errorHandler.setCommitRecovered(true);
        return errorHandler;
    }
}
