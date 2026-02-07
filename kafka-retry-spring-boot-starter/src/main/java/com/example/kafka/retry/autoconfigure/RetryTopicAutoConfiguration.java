package com.example.kafka.retry.autoconfigure;

import com.example.kafka.retry.classifier.DefaultErrorClassifier;
import com.example.kafka.retry.classifier.ErrorClassifier;
import com.example.kafka.retry.config.RetryTopicConfiguration;
import com.example.kafka.retry.core.ErrorClassification;
import com.example.kafka.retry.delay.DelayStrategy;
import com.example.kafka.retry.delay.FixedTierDelayStrategy;
import com.example.kafka.retry.header.HeaderCodec;
import com.example.kafka.retry.metrics.RetryMetricsRecorder;
import com.example.kafka.retry.router.RetryRouter;
import com.example.kafka.retry.router.TieredRetryRouter;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.datatype.jsr310.JavaTimeModule;
import io.micrometer.core.instrument.MeterRegistry;
import io.micrometer.core.instrument.simple.SimpleMeterRegistry;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.boot.autoconfigure.AutoConfiguration;
import org.springframework.boot.autoconfigure.condition.ConditionalOnBean;
import org.springframework.boot.autoconfigure.condition.ConditionalOnClass;
import org.springframework.boot.autoconfigure.condition.ConditionalOnMissingBean;
import org.springframework.boot.autoconfigure.condition.ConditionalOnProperty;
import org.springframework.boot.autoconfigure.kafka.KafkaAutoConfiguration;
import org.springframework.boot.context.properties.EnableConfigurationProperties;
import org.springframework.context.annotation.Bean;
import org.springframework.kafka.core.KafkaTemplate;

import java.time.Duration;
import java.util.HashMap;
import java.util.Map;

/**
 * Auto-configuration for Kafka Retry Framework.
 */
@AutoConfiguration(after = KafkaAutoConfiguration.class)
@ConditionalOnClass(KafkaTemplate.class)
@ConditionalOnProperty(prefix = "kafka.retry", name = "enabled", havingValue = "true", matchIfMissing = true)
@EnableConfigurationProperties(RetryTopicProperties.class)
public class RetryTopicAutoConfiguration {

    private static final Logger log = LoggerFactory.getLogger(RetryTopicAutoConfiguration.class);

    private final RetryTopicProperties properties;

    public RetryTopicAutoConfiguration(RetryTopicProperties properties) {
        this.properties = properties;
    }

    @Bean
    @ConditionalOnMissingBean
    public ObjectMapper retryObjectMapper() {
        ObjectMapper mapper = new ObjectMapper();
        mapper.registerModule(new JavaTimeModule());
        return mapper;
    }

    @Bean
    @ConditionalOnMissingBean
    public HeaderCodec headerCodec(ObjectMapper retryObjectMapper) {
        return new HeaderCodec(retryObjectMapper);
    }

    @Bean
    @ConditionalOnMissingBean
    public ErrorClassifier errorClassifier() {
        DefaultErrorClassifier classifier = new DefaultErrorClassifier();
        
        // Register custom retryable exceptions from config
        for (String className : properties.getErrorClassification().getRetryable()) {
            try {
                @SuppressWarnings("unchecked")
                Class<? extends Throwable> exClass = 
                        (Class<? extends Throwable>) Class.forName(className);
                classifier.register(exClass, ErrorClassification.RETRYABLE_TEMPORARY_ERROR);
                log.info("Registered retryable exception: {}", className);
            } catch (ClassNotFoundException e) {
                log.warn("Could not find retryable exception class: {}", className);
            }
        }

        // Register custom non-retryable exceptions from config
        for (String className : properties.getErrorClassification().getNonRetryable()) {
            try {
                @SuppressWarnings("unchecked")
                Class<? extends Throwable> exClass = 
                        (Class<? extends Throwable>) Class.forName(className);
                classifier.register(exClass, ErrorClassification.NON_RETRYABLE_BUSINESS_RULE);
                log.info("Registered non-retryable exception: {}", className);
            } catch (ClassNotFoundException e) {
                log.warn("Could not find non-retryable exception class: {}", className);
            }
        }

        return classifier;
    }

    @Bean
    @ConditionalOnMissingBean
    public RetryMetricsRecorder retryMetricsRecorder(
            @org.springframework.beans.factory.annotation.Autowired(required = false) 
            MeterRegistry meterRegistry) {
        if (meterRegistry == null) {
            log.info("No MeterRegistry found, using SimpleMeterRegistry");
            meterRegistry = new SimpleMeterRegistry();
        }
        return new RetryMetricsRecorder(meterRegistry);
    }

    @Bean
    @ConditionalOnMissingBean
    public Map<String, RetryTopicConfiguration> retryTopicConfigurations() {
        Map<String, RetryTopicConfiguration> configurations = new HashMap<>();

        for (Map.Entry<String, RetryTopicProperties.TopicRetryProperties> entry : 
                properties.getTopics().entrySet()) {
            
            String topicName = entry.getKey();
            RetryTopicProperties.TopicRetryProperties topicProps = entry.getValue();

            RetryTopicConfiguration.Builder builder = RetryTopicConfiguration.builder(topicName)
                    .mainTopicPartitions(topicProps.getMainPartitions())
                    .maxTotalRetryDuration(topicProps.getMaxTotalRetryDuration())
                    .includeRetryHistory(topicProps.isIncludeRetryHistory())
                    .historyMaxEntries(topicProps.getHistoryMaxEntries());

            // Add tiers
            for (RetryTopicProperties.TierProperties tierProps : topicProps.getTiers()) {
                builder.tier(RetryTopicConfiguration.RetryTierConfiguration.builder(tierProps.getTier())
                        .delay(tierProps.getDelay())
                        .partitions(tierProps.getPartitions())
                        .replicationFactor(tierProps.getReplicationFactor())
                        .retention(tierProps.getRetention())
                        .consumerGroup(tierProps.getConsumer().getConsumerGroup())
                        .concurrency(tierProps.getConsumer().getConcurrency())
                        .maxPollRecords(tierProps.getConsumer().getMaxPollRecords())
                        .maxPollInterval(tierProps.getConsumer().getMaxPollInterval())
                        .build());
            }

            // Add DLT config
            RetryTopicProperties.DltProperties dltProps = topicProps.getDlt();
            builder.dlt(RetryTopicConfiguration.DltConfiguration.builder()
                    .partitions(dltProps.getPartitions())
                    .replicationFactor(dltProps.getReplicationFactor())
                    .retention(dltProps.getRetention())
                    .alertOnArrival(dltProps.isAlertOnArrival())
                    .consumerGroup(dltProps.getConsumerGroup())
                    .build());

            configurations.put(topicName, builder.build());
            log.info("Configured retry topology for topic: {} with {} tiers", 
                    topicName, topicProps.getTiers().size());
        }

        return configurations;
    }

    @Bean
    @ConditionalOnMissingBean
    public Map<String, DelayStrategy> delayStrategies(
            Map<String, RetryTopicConfiguration> retryTopicConfigurations) {
        
        Map<String, DelayStrategy> strategies = new HashMap<>();
        
        for (Map.Entry<String, RetryTopicConfiguration> entry : retryTopicConfigurations.entrySet()) {
            strategies.put(entry.getKey(), entry.getValue().getDelayStrategy());
        }
        
        return strategies;
    }

    @Bean
    @ConditionalOnMissingBean
    @ConditionalOnBean(KafkaTemplate.class)
    public Map<String, RetryRouter> retryRouters(
            KafkaTemplate<Object, Object> kafkaTemplate,
            Map<String, RetryTopicConfiguration> retryTopicConfigurations,
            Map<String, DelayStrategy> delayStrategies,
            HeaderCodec headerCodec,
            RetryMetricsRecorder metricsRecorder) {
        
        Map<String, RetryRouter> routers = new HashMap<>();
        
        for (Map.Entry<String, RetryTopicConfiguration> entry : retryTopicConfigurations.entrySet()) {
            String topicName = entry.getKey();
            DelayStrategy delayStrategy = delayStrategies.get(topicName);
            
            TieredRetryRouter router = new TieredRetryRouter(
                    kafkaTemplate,
                    delayStrategy,
                    headerCodec,
                    metricsRecorder,
                    topicName
            );
            
            routers.put(topicName, router);
            log.info("Created retry router for topic: {}", topicName);
        }
        
        return routers;
    }
}
