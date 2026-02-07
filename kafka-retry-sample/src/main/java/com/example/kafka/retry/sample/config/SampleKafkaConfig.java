package com.example.kafka.retry.sample.config;

import com.example.kafka.retry.admin.repository.DltMessageRepository;
import com.example.kafka.retry.admin.repository.InMemoryDltMessageRepository;
import com.example.kafka.retry.admin.service.DltReplayService;
import com.example.kafka.retry.autoconfigure.RetryConsumerContainerFactory;
import com.example.kafka.retry.classifier.ErrorClassifier;
import com.example.kafka.retry.config.RetryTopicConfiguration;
import com.example.kafka.retry.header.HeaderCodec;
import com.example.kafka.retry.listener.DltMessageListener;
import com.example.kafka.retry.metrics.RetryMetricsRecorder;
import com.example.kafka.retry.router.RetryRouter;
import com.example.kafka.retry.sample.model.OrderEvent;
import com.example.kafka.retry.sample.processor.OrderProcessor;
import com.fasterxml.jackson.databind.ObjectMapper;
import org.apache.kafka.clients.consumer.ConsumerConfig;
import org.apache.kafka.clients.producer.ProducerConfig;
import org.apache.kafka.common.serialization.StringDeserializer;
import org.apache.kafka.common.serialization.StringSerializer;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.context.ApplicationEventPublisher;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import org.springframework.kafka.config.ConcurrentKafkaListenerContainerFactory;
import org.springframework.kafka.core.*;
import org.springframework.kafka.listener.ConcurrentMessageListenerContainer;
import org.springframework.kafka.support.serializer.JsonDeserializer;
import org.springframework.kafka.support.serializer.JsonSerializer;

import java.util.HashMap;
import java.util.List;
import java.util.Map;

/**
 * Sample application configuration demonstrating how to set up the retry framework.
 */
@Configuration
public class SampleKafkaConfig {

    private static final Logger log = LoggerFactory.getLogger(SampleKafkaConfig.class);

    private static final String ORDERS_TOPIC = "orders.events";

    @Value("${spring.kafka.bootstrap-servers:localhost:9092}")
    private String bootstrapServers;

    // ========== Producer Configuration ==========

    @Bean
    public ProducerFactory<String, Object> producerFactory(ObjectMapper objectMapper) {
        Map<String, Object> props = new HashMap<>();
        props.put(ProducerConfig.BOOTSTRAP_SERVERS_CONFIG, bootstrapServers);
        props.put(ProducerConfig.KEY_SERIALIZER_CLASS_CONFIG, StringSerializer.class);
        props.put(ProducerConfig.VALUE_SERIALIZER_CLASS_CONFIG, JsonSerializer.class);
        props.put(ProducerConfig.ACKS_CONFIG, "all");
        props.put(ProducerConfig.ENABLE_IDEMPOTENCE_CONFIG, true);
        props.put(ProducerConfig.RETRIES_CONFIG, 3);
        
        DefaultKafkaProducerFactory<String, Object> factory = new DefaultKafkaProducerFactory<>(props);
        factory.setValueSerializer(new JsonSerializer<>(objectMapper));
        return factory;
    }

    @Bean
    public KafkaTemplate<String, Object> kafkaTemplate(ProducerFactory<String, Object> producerFactory) {
        return new KafkaTemplate<>(producerFactory);
    }

    @Bean
    @SuppressWarnings("unchecked")
    public KafkaTemplate<Object, Object> retryKafkaTemplate(ProducerFactory<String, Object> producerFactory) {
        return new KafkaTemplate<>((ProducerFactory<Object, Object>) (ProducerFactory<?, ?>) producerFactory);
    }

    // ========== Consumer Configuration ==========

    @Bean
    public ConsumerFactory<String, OrderEvent> orderConsumerFactory(ObjectMapper objectMapper) {
        Map<String, Object> props = new HashMap<>();
        props.put(ConsumerConfig.BOOTSTRAP_SERVERS_CONFIG, bootstrapServers);
        props.put(ConsumerConfig.KEY_DESERIALIZER_CLASS_CONFIG, StringDeserializer.class);
        props.put(ConsumerConfig.VALUE_DESERIALIZER_CLASS_CONFIG, JsonDeserializer.class);
        props.put(ConsumerConfig.AUTO_OFFSET_RESET_CONFIG, "earliest");
        props.put(ConsumerConfig.ENABLE_AUTO_COMMIT_CONFIG, false);
        props.put(JsonDeserializer.TRUSTED_PACKAGES, "com.example.kafka.retry.sample.model");
        
        JsonDeserializer<OrderEvent> valueDeserializer = new JsonDeserializer<>(OrderEvent.class, objectMapper);
        valueDeserializer.addTrustedPackages("*");
        
        return new DefaultKafkaConsumerFactory<>(props, new StringDeserializer(), valueDeserializer);
    }

    // ========== Retry Framework Configuration ==========

    @Bean
    public RetryTopicConfiguration ordersRetryConfiguration() {
        return RetryTopicConfiguration.withDefaults(ORDERS_TOPIC);
    }

    @Bean
    public RetryRouter ordersRetryRouter(
            KafkaTemplate<Object, Object> retryKafkaTemplate,
            RetryTopicConfiguration ordersRetryConfiguration,
            HeaderCodec headerCodec,
            RetryMetricsRecorder metricsRecorder) {
        
        return new com.example.kafka.retry.router.TieredRetryRouter(
                retryKafkaTemplate,
                ordersRetryConfiguration.getDelayStrategy(),
                headerCodec,
                metricsRecorder,
                ORDERS_TOPIC
        );
    }

    @Bean
    public DltMessageRepository dltMessageRepository() {
        return new InMemoryDltMessageRepository();
    }

    @Bean
    public DltReplayService dltReplayService(
            DltMessageRepository dltMessageRepository,
            KafkaTemplate<Object, Object> retryKafkaTemplate,
            HeaderCodec headerCodec,
            RetryMetricsRecorder metricsRecorder,
            RetryRouter ordersRetryRouter) {
        
        return new DltReplayService(
                dltMessageRepository,
                retryKafkaTemplate,
                headerCodec,
                metricsRecorder,
                ordersRetryRouter
        );
    }

    // ========== Consumer Container Factory ==========

    @Bean
    public List<ConcurrentMessageListenerContainer<String, OrderEvent>> orderConsumerContainers(
            ConsumerFactory<String, OrderEvent> orderConsumerFactory,
            RetryTopicConfiguration ordersRetryConfiguration,
            OrderProcessor orderProcessor,
            ErrorClassifier errorClassifier,
            RetryRouter ordersRetryRouter,
            HeaderCodec headerCodec,
            RetryMetricsRecorder metricsRecorder,
            ApplicationEventPublisher eventPublisher,
            DltMessageRepository dltMessageRepository) {

        // DLT message handler that persists to repository
        DltMessageListener.DltMessageHandler<String, OrderEvent> dltHandler = context -> {
            com.example.kafka.retry.admin.model.DltMessage dltMessage = 
                    new com.example.kafka.retry.admin.model.DltMessage();
            
            dltMessage.setTopic(context.getMainTopic());
            dltMessage.setPartition(context.getPartition());
            dltMessage.setOffset(context.getOffset());
            dltMessage.setKey(context.getKey());
            dltMessage.setPayload(context.getValue() != null ? context.getValue().toString() : null);
            dltMessage.setCorrelationId(context.getCorrelationId());
            dltMessage.setDltArrivalTime(context.getDltTimestamp());
            dltMessage.setTotalRetryDurationMs(context.getTotalAttempts());
            dltMessage.setFinalErrorType(context.getLastErrorType());
            dltMessage.setFinalErrorMessage(context.getLastErrorMessage());
            dltMessage.setFinalExceptionClass(context.getLastExceptionClass());
            dltMessage.setDltReason(context.getDltReason());
            
            context.getMetadata().ifPresent(meta -> {
                dltMessage.setRetryCount(meta.getRetryCount());
                meta.getFirstFailureTime().ifPresent(dltMessage::setFirstFailureTime);
            });
            
            dltMessageRepository.save(dltMessage);
            log.info("DLT message persisted: correlationId={}", context.getCorrelationId());
        };

        RetryConsumerContainerFactory<String, OrderEvent> factory = 
                RetryConsumerContainerFactory.<String, OrderEvent>builder()
                        .consumerFactory(orderConsumerFactory)
                        .configuration(ordersRetryConfiguration)
                        .processor(orderProcessor)
                        .errorClassifier(errorClassifier)
                        .retryRouter(ordersRetryRouter)
                        .headerCodec(headerCodec)
                        .metricsRecorder(metricsRecorder)
                        .eventPublisher(eventPublisher)
                        .dltMessageHandler(dltHandler)
                        .build();

        List<ConcurrentMessageListenerContainer<String, OrderEvent>> containers = 
                factory.createAllContainers();

        // Start all containers
        containers.forEach(container -> {
            container.start();
            log.info("Started consumer container: {}", container.getBeanName());
        });

        return containers;
    }
}
