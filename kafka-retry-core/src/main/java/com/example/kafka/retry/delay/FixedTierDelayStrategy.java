package com.example.kafka.retry.delay;

import com.example.kafka.retry.core.ErrorClassification;
import com.example.kafka.retry.core.RetryMetadata;

import java.time.Duration;
import java.time.Instant;
import java.util.ArrayList;
import java.util.Collections;
import java.util.List;
import java.util.Objects;

/**
 * Delay strategy using fixed delays per tier.
 * <p>
 * Each tier has a configured delay. Messages progress through tiers
 * based on retry count until max retries is reached.
 * <p>
 * Default configuration:
 * <ul>
 *     <li>Tier 1: 30 seconds</li>
 *     <li>Tier 2: 5 minutes</li>
 *     <li>Tier 3: 30 minutes</li>
 *     <li>Tier 4: 2 hours</li>
 * </ul>
 */
public class FixedTierDelayStrategy implements DelayStrategy {

    private final List<TierConfig> tiers;
    private final int maxRetries;
    private final Duration maxTotalDuration;

    /**
     * Tier configuration.
     */
    public record TierConfig(int tierNumber, Duration delay) {
        public TierConfig {
            if (tierNumber < 1) {
                throw new IllegalArgumentException("tierNumber must be >= 1");
            }
            Objects.requireNonNull(delay, "delay must not be null");
            if (delay.isNegative() || delay.isZero()) {
                throw new IllegalArgumentException("delay must be positive");
            }
        }
    }

    private FixedTierDelayStrategy(List<TierConfig> tiers, int maxRetries, Duration maxTotalDuration) {
        this.tiers = Collections.unmodifiableList(new ArrayList<>(tiers));
        this.maxRetries = maxRetries;
        this.maxTotalDuration = maxTotalDuration;
    }

    /**
     * Creates strategy with default tier configuration:
     * - Tier 1: 30s
     * - Tier 2: 5m
     * - Tier 3: 30m
     * - Tier 4: 2h
     */
    public static FixedTierDelayStrategy withDefaults() {
        return builder()
                .tier(1, Duration.ofSeconds(30))
                .tier(2, Duration.ofMinutes(5))
                .tier(3, Duration.ofMinutes(30))
                .tier(4, Duration.ofHours(2))
                .maxRetries(4)
                .maxTotalDuration(Duration.ofHours(24))
                .build();
    }

    @Override
    public Instant calculateNextRetryTime(RetryMetadata metadata, ErrorClassification errorType) {
        int nextTier = getTargetTier(metadata);
        Duration delay = getDelayForTier(nextTier);
        return Instant.now().plus(delay);
    }

    @Override
    public int getTargetTier(RetryMetadata metadata) {
        // Retry count is 0-based, tier is 1-based
        int nextRetryNumber = metadata.getRetryCount() + 1;
        return Math.min(nextRetryNumber, tiers.size());
    }

    @Override
    public boolean isExhausted(RetryMetadata metadata) {
        // Check retry count
        if (metadata.getRetryCount() >= maxRetries) {
            return true;
        }

        // Check total duration
        if (maxTotalDuration != null && metadata.getFirstFailureTime().isPresent()) {
            Duration elapsed = Duration.between(metadata.getFirstFailureTime().get(), Instant.now());
            if (elapsed.compareTo(maxTotalDuration) >= 0) {
                return true;
            }
        }

        return false;
    }

    @Override
    public Duration getDelayForTier(int tier) {
        if (tier < 1 || tier > tiers.size()) {
            // Return last tier's delay for out of range
            return tiers.get(tiers.size() - 1).delay();
        }
        return tiers.get(tier - 1).delay();
    }

    @Override
    public int getMaxRetries() {
        return maxRetries;
    }

    @Override
    public int getTierCount() {
        return tiers.size();
    }

    /**
     * Gets all tier configurations.
     */
    public List<TierConfig> getTiers() {
        return tiers;
    }

    /**
     * Gets the max total duration allowed for retries.
     */
    public Duration getMaxTotalDuration() {
        return maxTotalDuration;
    }

    /**
     * Creates a builder for custom configuration.
     */
    public static Builder builder() {
        return new Builder();
    }

    public static class Builder {
        private final List<TierConfig> tiers = new ArrayList<>();
        private int maxRetries = 4;
        private Duration maxTotalDuration = Duration.ofHours(24);

        /**
         * Adds a tier with the specified delay.
         *
         * @param tierNumber tier number (1-based)
         * @param delay delay for this tier
         * @return this builder
         */
        public Builder tier(int tierNumber, Duration delay) {
            tiers.add(new TierConfig(tierNumber, delay));
            return this;
        }

        /**
         * Sets the maximum number of retry attempts.
         *
         * @param maxRetries max retries (default: 4)
         * @return this builder
         */
        public Builder maxRetries(int maxRetries) {
            this.maxRetries = maxRetries;
            return this;
        }

        /**
         * Sets the maximum total duration for retries.
         * After this duration, messages go to DLT regardless of retry count.
         *
         * @param maxTotalDuration max duration (default: 24 hours)
         * @return this builder
         */
        public Builder maxTotalDuration(Duration maxTotalDuration) {
            this.maxTotalDuration = maxTotalDuration;
            return this;
        }

        public FixedTierDelayStrategy build() {
            if (tiers.isEmpty()) {
                throw new IllegalStateException("At least one tier must be configured");
            }
            // Sort tiers by tier number
            tiers.sort((a, b) -> Integer.compare(a.tierNumber(), b.tierNumber()));
            return new FixedTierDelayStrategy(tiers, maxRetries, maxTotalDuration);
        }
    }

    @Override
    public String toString() {
        return String.format("FixedTierDelayStrategy[tiers=%d, maxRetries=%d, maxDuration=%s]",
                tiers.size(), maxRetries, maxTotalDuration);
    }
}
