package com.example.kafka.retry.delay;

import com.example.kafka.retry.core.ErrorClassification;
import com.example.kafka.retry.core.RetryMetadata;

import java.time.Duration;
import java.time.Instant;

/**
 * Strategy for calculating retry delays.
 */
public interface DelayStrategy {

    /**
     * Calculates the next retry time.
     *
     * @param metadata current retry metadata
     * @param errorType the error classification
     * @return when the next retry should occur
     */
    Instant calculateNextRetryTime(RetryMetadata metadata, ErrorClassification errorType);

    /**
     * Gets the target tier for the next retry.
     *
     * @param metadata current retry metadata
     * @return the tier number (1-based)
     */
    int getTargetTier(RetryMetadata metadata);

    /**
     * Checks if max retries have been exhausted.
     *
     * @param metadata current retry metadata
     * @return true if no more retries should be attempted
     */
    boolean isExhausted(RetryMetadata metadata);

    /**
     * Gets the delay for a specific tier.
     *
     * @param tier the tier number
     * @return the delay duration
     */
    Duration getDelayForTier(int tier);

    /**
     * Gets the maximum number of retry attempts.
     *
     * @return max retries
     */
    int getMaxRetries();

    /**
     * Gets the total number of tiers.
     *
     * @return tier count
     */
    int getTierCount();
}
