package com.example.kafka.retry.config;

import com.example.kafka.retry.delay.DelayStrategy;
import com.example.kafka.retry.delay.FixedTierDelayStrategy;

import java.time.Duration;
import java.util.ArrayList;
import java.util.Collections;
import java.util.List;
import java.util.Objects;

/**
 * Configuration for a retry topic topology.
 * <p>
 * Defines the structure of retry topics, delays, and consumer settings
 * for a given main topic.
 */
public class RetryTopicConfiguration {

    private final String mainTopic;
    private final int mainTopicPartitions;
    private final List<RetryTierConfiguration> tiers;
    private final DltConfiguration dltConfiguration;
    private final DelayStrategy delayStrategy;
    private final Duration maxTotalRetryDuration;
    private final boolean includeRetryHistory;
    private final int historyMaxEntries;

    private RetryTopicConfiguration(Builder builder) {
        this.mainTopic = builder.mainTopic;
        this.mainTopicPartitions = builder.mainTopicPartitions;
        this.tiers = Collections.unmodifiableList(new ArrayList<>(builder.tiers));
        this.dltConfiguration = builder.dltConfiguration;
        this.delayStrategy = builder.delayStrategy;
        this.maxTotalRetryDuration = builder.maxTotalRetryDuration;
        this.includeRetryHistory = builder.includeRetryHistory;
        this.historyMaxEntries = builder.historyMaxEntries;
    }

    public String getMainTopic() {
        return mainTopic;
    }

    public int getMainTopicPartitions() {
        return mainTopicPartitions;
    }

    public List<RetryTierConfiguration> getTiers() {
        return tiers;
    }

    public DltConfiguration getDltConfiguration() {
        return dltConfiguration;
    }

    public DelayStrategy getDelayStrategy() {
        return delayStrategy;
    }

    public Duration getMaxTotalRetryDuration() {
        return maxTotalRetryDuration;
    }

    public boolean isIncludeRetryHistory() {
        return includeRetryHistory;
    }

    public int getHistoryMaxEntries() {
        return historyMaxEntries;
    }

    /**
     * Gets the retry topic name for a tier.
     */
    public String getRetryTopicName(int tier) {
        return mainTopic + ".retry-" + tier;
    }

    /**
     * Gets the DLT topic name.
     */
    public String getDltTopicName() {
        return mainTopic + ".dlt";
    }

    /**
     * Gets all topic names (main + retry + DLT).
     */
    public List<String> getAllTopicNames() {
        List<String> topics = new ArrayList<>();
        topics.add(mainTopic);
        for (int i = 1; i <= tiers.size(); i++) {
            topics.add(getRetryTopicName(i));
        }
        topics.add(getDltTopicName());
        return topics;
    }

    public static Builder builder(String mainTopic) {
        return new Builder(mainTopic);
    }

    /**
     * Creates a default configuration for a topic.
     */
    public static RetryTopicConfiguration withDefaults(String mainTopic) {
        return builder(mainTopic)
                .mainTopicPartitions(12)
                .tier(RetryTierConfiguration.builder(1)
                        .delay(Duration.ofSeconds(30))
                        .partitions(6)
                        .retention(Duration.ofHours(2))
                        .concurrency(2)
                        .maxPollRecords(100)
                        .maxPollInterval(Duration.ofMinutes(1))
                        .build())
                .tier(RetryTierConfiguration.builder(2)
                        .delay(Duration.ofMinutes(5))
                        .partitions(4)
                        .retention(Duration.ofHours(6))
                        .concurrency(2)
                        .maxPollRecords(50)
                        .maxPollInterval(Duration.ofMinutes(10))
                        .build())
                .tier(RetryTierConfiguration.builder(3)
                        .delay(Duration.ofMinutes(30))
                        .partitions(2)
                        .retention(Duration.ofHours(24))
                        .concurrency(1)
                        .maxPollRecords(20)
                        .maxPollInterval(Duration.ofMinutes(45))
                        .build())
                .tier(RetryTierConfiguration.builder(4)
                        .delay(Duration.ofHours(2))
                        .partitions(2)
                        .retention(Duration.ofHours(48))
                        .concurrency(1)
                        .maxPollRecords(10)
                        .maxPollInterval(Duration.ofHours(3))
                        .build())
                .dlt(DltConfiguration.builder()
                        .partitions(2)
                        .retention(Duration.ofDays(30))
                        .alertOnArrival(true)
                        .build())
                .maxTotalRetryDuration(Duration.ofHours(24))
                .includeRetryHistory(true)
                .historyMaxEntries(10)
                .build();
    }

    public static class Builder {
        private final String mainTopic;
        private int mainTopicPartitions = 12;
        private final List<RetryTierConfiguration> tiers = new ArrayList<>();
        private DltConfiguration dltConfiguration;
        private DelayStrategy delayStrategy;
        private Duration maxTotalRetryDuration = Duration.ofHours(24);
        private boolean includeRetryHistory = true;
        private int historyMaxEntries = 10;

        private Builder(String mainTopic) {
            this.mainTopic = Objects.requireNonNull(mainTopic);
        }

        public Builder mainTopicPartitions(int partitions) {
            this.mainTopicPartitions = partitions;
            return this;
        }

        public Builder tier(RetryTierConfiguration tierConfig) {
            this.tiers.add(tierConfig);
            return this;
        }

        public Builder dlt(DltConfiguration dltConfig) {
            this.dltConfiguration = dltConfig;
            return this;
        }

        public Builder delayStrategy(DelayStrategy strategy) {
            this.delayStrategy = strategy;
            return this;
        }

        public Builder maxTotalRetryDuration(Duration duration) {
            this.maxTotalRetryDuration = duration;
            return this;
        }

        public Builder includeRetryHistory(boolean include) {
            this.includeRetryHistory = include;
            return this;
        }

        public Builder historyMaxEntries(int max) {
            this.historyMaxEntries = max;
            return this;
        }

        public RetryTopicConfiguration build() {
            // Sort tiers by tier number
            tiers.sort((a, b) -> Integer.compare(a.getTierNumber(), b.getTierNumber()));

            // Create default DLT config if not provided
            if (dltConfiguration == null) {
                dltConfiguration = DltConfiguration.builder().build();
            }

            // Create delay strategy from tier configurations if not provided
            if (delayStrategy == null) {
                FixedTierDelayStrategy.Builder strategyBuilder = FixedTierDelayStrategy.builder();
                for (RetryTierConfiguration tier : tiers) {
                    strategyBuilder.tier(tier.getTierNumber(), tier.getDelay());
                }
                strategyBuilder.maxRetries(tiers.size());
                strategyBuilder.maxTotalDuration(maxTotalRetryDuration);
                delayStrategy = strategyBuilder.build();
            }

            return new RetryTopicConfiguration(this);
        }
    }

    /**
     * Configuration for a single retry tier.
     */
    public static class RetryTierConfiguration {
        private final int tierNumber;
        private final Duration delay;
        private final int partitions;
        private final int replicationFactor;
        private final Duration retention;
        private final String consumerGroup;
        private final int concurrency;
        private final int maxPollRecords;
        private final Duration maxPollInterval;

        private RetryTierConfiguration(TierBuilder builder) {
            this.tierNumber = builder.tierNumber;
            this.delay = builder.delay;
            this.partitions = builder.partitions;
            this.replicationFactor = builder.replicationFactor;
            this.retention = builder.retention;
            this.consumerGroup = builder.consumerGroup;
            this.concurrency = builder.concurrency;
            this.maxPollRecords = builder.maxPollRecords;
            this.maxPollInterval = builder.maxPollInterval;
        }

        public int getTierNumber() { return tierNumber; }
        public Duration getDelay() { return delay; }
        public int getPartitions() { return partitions; }
        public int getReplicationFactor() { return replicationFactor; }
        public Duration getRetention() { return retention; }
        public String getConsumerGroup() { return consumerGroup; }
        public int getConcurrency() { return concurrency; }
        public int getMaxPollRecords() { return maxPollRecords; }
        public Duration getMaxPollInterval() { return maxPollInterval; }

        public static TierBuilder builder(int tierNumber) {
            return new TierBuilder(tierNumber);
        }

        public static class TierBuilder {
            private final int tierNumber;
            private Duration delay = Duration.ofSeconds(30);
            private int partitions = 4;
            private int replicationFactor = 3;
            private Duration retention = Duration.ofHours(6);
            private String consumerGroup;
            private int concurrency = 2;
            private int maxPollRecords = 100;
            private Duration maxPollInterval = Duration.ofMinutes(5);

            private TierBuilder(int tierNumber) {
                this.tierNumber = tierNumber;
            }

            public TierBuilder delay(Duration delay) {
                this.delay = delay;
                return this;
            }

            public TierBuilder partitions(int partitions) {
                this.partitions = partitions;
                return this;
            }

            public TierBuilder replicationFactor(int factor) {
                this.replicationFactor = factor;
                return this;
            }

            public TierBuilder retention(Duration retention) {
                this.retention = retention;
                return this;
            }

            public TierBuilder consumerGroup(String group) {
                this.consumerGroup = group;
                return this;
            }

            public TierBuilder concurrency(int concurrency) {
                this.concurrency = concurrency;
                return this;
            }

            public TierBuilder maxPollRecords(int maxPollRecords) {
                this.maxPollRecords = maxPollRecords;
                return this;
            }

            public TierBuilder maxPollInterval(Duration interval) {
                this.maxPollInterval = interval;
                return this;
            }

            public RetryTierConfiguration build() {
                return new RetryTierConfiguration(this);
            }
        }
    }

    /**
     * Configuration for Dead Letter Topic.
     */
    public static class DltConfiguration {
        private final int partitions;
        private final int replicationFactor;
        private final Duration retention;
        private final boolean alertOnArrival;
        private final String consumerGroup;

        private DltConfiguration(DltBuilder builder) {
            this.partitions = builder.partitions;
            this.replicationFactor = builder.replicationFactor;
            this.retention = builder.retention;
            this.alertOnArrival = builder.alertOnArrival;
            this.consumerGroup = builder.consumerGroup;
        }

        public int getPartitions() { return partitions; }
        public int getReplicationFactor() { return replicationFactor; }
        public Duration getRetention() { return retention; }
        public boolean isAlertOnArrival() { return alertOnArrival; }
        public String getConsumerGroup() { return consumerGroup; }

        public static DltBuilder builder() {
            return new DltBuilder();
        }

        public static class DltBuilder {
            private int partitions = 2;
            private int replicationFactor = 3;
            private Duration retention = Duration.ofDays(30);
            private boolean alertOnArrival = true;
            private String consumerGroup;

            public DltBuilder partitions(int partitions) {
                this.partitions = partitions;
                return this;
            }

            public DltBuilder replicationFactor(int factor) {
                this.replicationFactor = factor;
                return this;
            }

            public DltBuilder retention(Duration retention) {
                this.retention = retention;
                return this;
            }

            public DltBuilder alertOnArrival(boolean alert) {
                this.alertOnArrival = alert;
                return this;
            }

            public DltBuilder consumerGroup(String group) {
                this.consumerGroup = group;
                return this;
            }

            public DltConfiguration build() {
                return new DltConfiguration(this);
            }
        }
    }
}
