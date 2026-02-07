package com.example.kafka.retry.autoconfigure;

import com.example.kafka.retry.classifier.ErrorClassifier;
import com.example.kafka.retry.config.RetryTopicConfiguration;
import com.example.kafka.retry.header.HeaderCodec;
import com.example.kafka.retry.listener.DelayedRetryMessageListener;
import com.example.kafka.retry.listener.DltMessageListener;
import com.example.kafka.retry.listener.RetryAwareMessageListener;
import com.example.kafka.retry.metrics.RetryMetricsRecorder;
import com.example.kafka.retry.processor.MessageProcessor;
import com.example.kafka.retry.router.RetryRouter;
import org.apache.kafka.clients.consumer.ConsumerConfig;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.context.ApplicationEventPublisher;
import org.springframework.kafka.config.ConcurrentKafkaListenerContainerFactory;
import org.springframework.kafka.core.ConsumerFactory;
import org.springframework.kafka.core.DefaultKafkaConsumerFactory;
import org.springframework.kafka.listener.ConcurrentMessageListenerContainer;
import org.springframework.kafka.listener.ContainerProperties;

import java.time.Duration;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;

/**
 * Factory for creating Kafka consumer containers for the entire retry topology.
 * <p>
 * Creates:
 * <ul>
 *     <li>Main topic consumer container</li>
 *     <li>Retry tier consumer containers (one per tier)</li>
 *     <li>DLT consumer container</li>
 * </ul>
 *
 * @param <K> the key type
 * @param <V> the value type
 */
public class RetryConsumerContainerFactory<K, V> {

    private static final Logger log = LoggerFactory.getLogger(RetryConsumerContainerFactory.class);

    private final ConsumerFactory<K, V> baseConsumerFactory;
    private final RetryTopicConfiguration configuration;
    private final MessageProcessor<V> processor;
    private final ErrorClassifier errorClassifier;
    private final RetryRouter retryRouter;
    private final HeaderCodec headerCodec;
    private final RetryMetricsRecorder metricsRecorder;
    private final ApplicationEventPublisher eventPublisher;
    private final DltMessageListener.DltMessageHandler<K, V> dltMessageHandler;

    public RetryConsumerContainerFactory(
            ConsumerFactory<K, V> baseConsumerFactory,
            RetryTopicConfiguration configuration,
            MessageProcessor<V> processor,
            ErrorClassifier errorClassifier,
            RetryRouter retryRouter,
            HeaderCodec headerCodec,
            RetryMetricsRecorder metricsRecorder,
            ApplicationEventPublisher eventPublisher,
            DltMessageListener.DltMessageHandler<K, V> dltMessageHandler) {
        
        this.baseConsumerFactory = baseConsumerFactory;
        this.configuration = configuration;
        this.processor = processor;
        this.errorClassifier = errorClassifier;
        this.retryRouter = retryRouter;
        this.headerCodec = headerCodec;
        this.metricsRecorder = metricsRecorder;
        this.eventPublisher = eventPublisher;
        this.dltMessageHandler = dltMessageHandler;
    }

    /**
     * Creates all consumer containers for the retry topology.
     *
     * @return list of all containers
     */
    public List<ConcurrentMessageListenerContainer<K, V>> createAllContainers() {
        List<ConcurrentMessageListenerContainer<K, V>> containers = new ArrayList<>();

        // Main topic container
        containers.add(createMainTopicContainer());

        // Retry tier containers
        for (RetryTopicConfiguration.RetryTierConfiguration tier : configuration.getTiers()) {
            containers.add(createRetryTierContainer(tier));
        }

        // DLT container
        containers.add(createDltContainer());

        log.info("Created {} consumer containers for topic: {}", 
                containers.size(), configuration.getMainTopic());

        return containers;
    }

    /**
     * Creates the main topic consumer container.
     */
    public ConcurrentMessageListenerContainer<K, V> createMainTopicContainer() {
        String groupId = configuration.getMainTopic() + "-main-processor";
        
        Map<String, Object> consumerProps = new HashMap<>(getBaseConsumerProps());
        consumerProps.put(ConsumerConfig.GROUP_ID_CONFIG, groupId);
        consumerProps.put(ConsumerConfig.MAX_POLL_RECORDS_CONFIG, 500);
        consumerProps.put(ConsumerConfig.MAX_POLL_INTERVAL_MS_CONFIG, 300000); // 5 minutes
        consumerProps.put(ConsumerConfig.ENABLE_AUTO_COMMIT_CONFIG, false);

        ConsumerFactory<K, V> consumerFactory = new DefaultKafkaConsumerFactory<>(consumerProps);

        ContainerProperties containerProps = new ContainerProperties(configuration.getMainTopic());
        containerProps.setAckMode(ContainerProperties.AckMode.MANUAL_IMMEDIATE);
        containerProps.setMessageListener(new RetryAwareMessageListener<>(
                processor,
                errorClassifier,
                retryRouter,
                headerCodec,
                metricsRecorder,
                configuration.getMainTopic()
        ));

        ConcurrentMessageListenerContainer<K, V> container = 
                new ConcurrentMessageListenerContainer<>(consumerFactory, containerProps);
        container.setConcurrency(6); // High concurrency for main topic
        container.setBeanName(configuration.getMainTopic() + "-main-container");

        log.info("Created main topic container: topic={} groupId={} concurrency={}",
                configuration.getMainTopic(), groupId, 6);

        return container;
    }

    /**
     * Creates a retry tier consumer container.
     */
    public ConcurrentMessageListenerContainer<K, V> createRetryTierContainer(
            RetryTopicConfiguration.RetryTierConfiguration tierConfig) {
        
        int tier = tierConfig.getTierNumber();
        String retryTopic = configuration.getRetryTopicName(tier);
        String groupId = tierConfig.getConsumerGroup() != null 
                ? tierConfig.getConsumerGroup() 
                : configuration.getMainTopic() + "-retry-" + tier + "-processor";

        Map<String, Object> consumerProps = new HashMap<>(getBaseConsumerProps());
        consumerProps.put(ConsumerConfig.GROUP_ID_CONFIG, groupId);
        consumerProps.put(ConsumerConfig.MAX_POLL_RECORDS_CONFIG, tierConfig.getMaxPollRecords());
        // Add buffer to max.poll.interval to accommodate delay
        long maxPollMs = tierConfig.getMaxPollInterval().toMillis() + tierConfig.getDelay().toMillis();
        consumerProps.put(ConsumerConfig.MAX_POLL_INTERVAL_MS_CONFIG, (int) maxPollMs);
        consumerProps.put(ConsumerConfig.ENABLE_AUTO_COMMIT_CONFIG, false);

        ConsumerFactory<K, V> consumerFactory = new DefaultKafkaConsumerFactory<>(consumerProps);

        ContainerProperties containerProps = new ContainerProperties(retryTopic);
        containerProps.setAckMode(ContainerProperties.AckMode.MANUAL_IMMEDIATE);
        
        DelayedRetryMessageListener<K, V> listener = new DelayedRetryMessageListener<>(
                processor,
                errorClassifier,
                retryRouter,
                headerCodec,
                metricsRecorder,
                configuration.getMainTopic(),
                tier,
                tierConfig.getDelay()
        );
        containerProps.setMessageListener(listener);

        ConcurrentMessageListenerContainer<K, V> container = 
                new ConcurrentMessageListenerContainer<>(consumerFactory, containerProps);
        container.setConcurrency(tierConfig.getConcurrency());
        container.setBeanName(configuration.getMainTopic() + "-retry-" + tier + "-container");

        log.info("Created retry tier container: topic={} tier={} groupId={} concurrency={} delay={}",
                retryTopic, tier, groupId, tierConfig.getConcurrency(), tierConfig.getDelay());

        return container;
    }

    /**
     * Creates the DLT consumer container.
     */
    public ConcurrentMessageListenerContainer<K, V> createDltContainer() {
        String dltTopic = configuration.getDltTopicName();
        RetryTopicConfiguration.DltConfiguration dltConfig = configuration.getDltConfiguration();
        
        String groupId = dltConfig.getConsumerGroup() != null 
                ? dltConfig.getConsumerGroup() 
                : configuration.getMainTopic() + "-dlt-processor";

        Map<String, Object> consumerProps = new HashMap<>(getBaseConsumerProps());
        consumerProps.put(ConsumerConfig.GROUP_ID_CONFIG, groupId);
        consumerProps.put(ConsumerConfig.MAX_POLL_RECORDS_CONFIG, 50);
        consumerProps.put(ConsumerConfig.MAX_POLL_INTERVAL_MS_CONFIG, 300000);
        consumerProps.put(ConsumerConfig.ENABLE_AUTO_COMMIT_CONFIG, false);

        ConsumerFactory<K, V> consumerFactory = new DefaultKafkaConsumerFactory<>(consumerProps);

        ContainerProperties containerProps = new ContainerProperties(dltTopic);
        containerProps.setAckMode(ContainerProperties.AckMode.MANUAL_IMMEDIATE);
        containerProps.setMessageListener(new DltMessageListener<>(
                headerCodec,
                eventPublisher,
                dltMessageHandler,
                configuration.getMainTopic()
        ));

        ConcurrentMessageListenerContainer<K, V> container = 
                new ConcurrentMessageListenerContainer<>(consumerFactory, containerProps);
        container.setConcurrency(1); // Single consumer for DLT
        container.setBeanName(configuration.getMainTopic() + "-dlt-container");

        log.info("Created DLT container: topic={} groupId={}", dltTopic, groupId);

        return container;
    }

    @SuppressWarnings("unchecked")
    private Map<String, Object> getBaseConsumerProps() {
        if (baseConsumerFactory instanceof DefaultKafkaConsumerFactory) {
            return new HashMap<>(((DefaultKafkaConsumerFactory<K, V>) baseConsumerFactory)
                    .getConfigurationProperties());
        }
        return new HashMap<>();
    }

    /**
     * Builder for creating RetryConsumerContainerFactory.
     */
    public static <K, V> Builder<K, V> builder() {
        return new Builder<>();
    }

    public static class Builder<K, V> {
        private ConsumerFactory<K, V> baseConsumerFactory;
        private RetryTopicConfiguration configuration;
        private MessageProcessor<V> processor;
        private ErrorClassifier errorClassifier;
        private RetryRouter retryRouter;
        private HeaderCodec headerCodec;
        private RetryMetricsRecorder metricsRecorder;
        private ApplicationEventPublisher eventPublisher;
        private DltMessageListener.DltMessageHandler<K, V> dltMessageHandler;

        public Builder<K, V> consumerFactory(ConsumerFactory<K, V> factory) {
            this.baseConsumerFactory = factory;
            return this;
        }

        public Builder<K, V> configuration(RetryTopicConfiguration config) {
            this.configuration = config;
            return this;
        }

        public Builder<K, V> processor(MessageProcessor<V> processor) {
            this.processor = processor;
            return this;
        }

        public Builder<K, V> errorClassifier(ErrorClassifier classifier) {
            this.errorClassifier = classifier;
            return this;
        }

        public Builder<K, V> retryRouter(RetryRouter router) {
            this.retryRouter = router;
            return this;
        }

        public Builder<K, V> headerCodec(HeaderCodec codec) {
            this.headerCodec = codec;
            return this;
        }

        public Builder<K, V> metricsRecorder(RetryMetricsRecorder recorder) {
            this.metricsRecorder = recorder;
            return this;
        }

        public Builder<K, V> eventPublisher(ApplicationEventPublisher publisher) {
            this.eventPublisher = publisher;
            return this;
        }

        public Builder<K, V> dltMessageHandler(DltMessageListener.DltMessageHandler<K, V> handler) {
            this.dltMessageHandler = handler;
            return this;
        }

        public RetryConsumerContainerFactory<K, V> build() {
            return new RetryConsumerContainerFactory<>(
                    baseConsumerFactory,
                    configuration,
                    processor,
                    errorClassifier,
                    retryRouter,
                    headerCodec,
                    metricsRecorder,
                    eventPublisher,
                    dltMessageHandler
            );
        }
    }
}
