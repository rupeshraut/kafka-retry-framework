package com.example.kafka.retry.autoconfigure;

import org.springframework.boot.context.properties.ConfigurationProperties;

import java.time.Duration;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;

/**
 * Configuration properties for the Kafka retry framework.
 */
@ConfigurationProperties(prefix = "kafka.retry")
public class RetryTopicProperties {

    private boolean enabled = true;
    private Map<String, TopicRetryProperties> topics = new HashMap<>();
    private ErrorClassificationProperties errorClassification = new ErrorClassificationProperties();
    private boolean autoCreateTopics = true;
    private int defaultReplicationFactor = 3;

    // Getters and setters
    public boolean isEnabled() { return enabled; }
    public void setEnabled(boolean enabled) { this.enabled = enabled; }

    public Map<String, TopicRetryProperties> getTopics() { return topics; }
    public void setTopics(Map<String, TopicRetryProperties> topics) { this.topics = topics; }

    public ErrorClassificationProperties getErrorClassification() { return errorClassification; }
    public void setErrorClassification(ErrorClassificationProperties errorClassification) { 
        this.errorClassification = errorClassification; 
    }

    public boolean isAutoCreateTopics() { return autoCreateTopics; }
    public void setAutoCreateTopics(boolean autoCreateTopics) { this.autoCreateTopics = autoCreateTopics; }

    public int getDefaultReplicationFactor() { return defaultReplicationFactor; }
    public void setDefaultReplicationFactor(int defaultReplicationFactor) { 
        this.defaultReplicationFactor = defaultReplicationFactor; 
    }

    public static class TopicRetryProperties {
        private int mainPartitions = 12;
        private Duration maxTotalRetryDuration = Duration.ofHours(24);
        private boolean includeRetryHistory = true;
        private int historyMaxEntries = 10;
        private List<TierProperties> tiers = new ArrayList<>();
        private DltProperties dlt = new DltProperties();

        public int getMainPartitions() { return mainPartitions; }
        public void setMainPartitions(int mainPartitions) { this.mainPartitions = mainPartitions; }

        public Duration getMaxTotalRetryDuration() { return maxTotalRetryDuration; }
        public void setMaxTotalRetryDuration(Duration maxTotalRetryDuration) { 
            this.maxTotalRetryDuration = maxTotalRetryDuration; 
        }

        public boolean isIncludeRetryHistory() { return includeRetryHistory; }
        public void setIncludeRetryHistory(boolean includeRetryHistory) { 
            this.includeRetryHistory = includeRetryHistory; 
        }

        public int getHistoryMaxEntries() { return historyMaxEntries; }
        public void setHistoryMaxEntries(int historyMaxEntries) { this.historyMaxEntries = historyMaxEntries; }

        public List<TierProperties> getTiers() { return tiers; }
        public void setTiers(List<TierProperties> tiers) { this.tiers = tiers; }

        public DltProperties getDlt() { return dlt; }
        public void setDlt(DltProperties dlt) { this.dlt = dlt; }
    }

    public static class TierProperties {
        private int tier;
        private Duration delay = Duration.ofSeconds(30);
        private int partitions = 4;
        private int replicationFactor = 3;
        private Duration retention = Duration.ofHours(6);
        private ConsumerProperties consumer = new ConsumerProperties();

        public int getTier() { return tier; }
        public void setTier(int tier) { this.tier = tier; }

        public Duration getDelay() { return delay; }
        public void setDelay(Duration delay) { this.delay = delay; }

        public int getPartitions() { return partitions; }
        public void setPartitions(int partitions) { this.partitions = partitions; }

        public int getReplicationFactor() { return replicationFactor; }
        public void setReplicationFactor(int replicationFactor) { this.replicationFactor = replicationFactor; }

        public Duration getRetention() { return retention; }
        public void setRetention(Duration retention) { this.retention = retention; }

        public ConsumerProperties getConsumer() { return consumer; }
        public void setConsumer(ConsumerProperties consumer) { this.consumer = consumer; }
    }

    public static class ConsumerProperties {
        private String consumerGroup;
        private int concurrency = 2;
        private int maxPollRecords = 100;
        private Duration maxPollInterval = Duration.ofMinutes(5);

        public String getConsumerGroup() { return consumerGroup; }
        public void setConsumerGroup(String consumerGroup) { this.consumerGroup = consumerGroup; }

        public int getConcurrency() { return concurrency; }
        public void setConcurrency(int concurrency) { this.concurrency = concurrency; }

        public int getMaxPollRecords() { return maxPollRecords; }
        public void setMaxPollRecords(int maxPollRecords) { this.maxPollRecords = maxPollRecords; }

        public Duration getMaxPollInterval() { return maxPollInterval; }
        public void setMaxPollInterval(Duration maxPollInterval) { this.maxPollInterval = maxPollInterval; }
    }

    public static class DltProperties {
        private int partitions = 2;
        private int replicationFactor = 3;
        private Duration retention = Duration.ofDays(30);
        private boolean alertOnArrival = true;
        private String consumerGroup;

        public int getPartitions() { return partitions; }
        public void setPartitions(int partitions) { this.partitions = partitions; }

        public int getReplicationFactor() { return replicationFactor; }
        public void setReplicationFactor(int replicationFactor) { this.replicationFactor = replicationFactor; }

        public Duration getRetention() { return retention; }
        public void setRetention(Duration retention) { this.retention = retention; }

        public boolean isAlertOnArrival() { return alertOnArrival; }
        public void setAlertOnArrival(boolean alertOnArrival) { this.alertOnArrival = alertOnArrival; }

        public String getConsumerGroup() { return consumerGroup; }
        public void setConsumerGroup(String consumerGroup) { this.consumerGroup = consumerGroup; }
    }

    public static class ErrorClassificationProperties {
        private List<String> retryable = new ArrayList<>();
        private List<String> nonRetryable = new ArrayList<>();

        public List<String> getRetryable() { return retryable; }
        public void setRetryable(List<String> retryable) { this.retryable = retryable; }

        public List<String> getNonRetryable() { return nonRetryable; }
        public void setNonRetryable(List<String> nonRetryable) { this.nonRetryable = nonRetryable; }
    }
}
