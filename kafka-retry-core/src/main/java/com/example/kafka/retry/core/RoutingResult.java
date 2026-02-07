package com.example.kafka.retry.core;

import java.time.Instant;
import java.util.Objects;

/**
 * Result of routing a failed message to a retry topic or DLT.
 *
 * @param targetTopic the topic the message was routed to
 * @param targetPartition the partition (may be -1 if not yet assigned)
 * @param offset the offset in the target topic (-1 if async)
 * @param tier the retry tier (0 for DLT)
 * @param isDlt true if message was routed to Dead Letter Topic
 * @param routedAt when the routing occurred
 * @param scheduledRetryTime when the next retry should occur (null for DLT)
 */
public record RoutingResult(
        String targetTopic,
        int targetPartition,
        long offset,
        int tier,
        boolean isDlt,
        Instant routedAt,
        Instant scheduledRetryTime
) {
    public RoutingResult {
        Objects.requireNonNull(targetTopic, "targetTopic must not be null");
        Objects.requireNonNull(routedAt, "routedAt must not be null");
    }

    /**
     * Creates a routing result for a retry topic.
     *
     * @param targetTopic the retry topic
     * @param tier the retry tier
     * @param scheduledRetryTime when retry should occur
     * @return RoutingResult for retry
     */
    public static RoutingResult forRetry(String targetTopic, int tier, Instant scheduledRetryTime) {
        return new RoutingResult(
                targetTopic,
                -1,
                -1,
                tier,
                false,
                Instant.now(),
                scheduledRetryTime
        );
    }

    /**
     * Creates a routing result for a retry topic with known offset.
     *
     * @param targetTopic the retry topic
     * @param partition the partition
     * @param offset the offset
     * @param tier the retry tier
     * @param scheduledRetryTime when retry should occur
     * @return RoutingResult for retry
     */
    public static RoutingResult forRetry(String targetTopic, int partition, long offset, 
                                         int tier, Instant scheduledRetryTime) {
        return new RoutingResult(
                targetTopic,
                partition,
                offset,
                tier,
                false,
                Instant.now(),
                scheduledRetryTime
        );
    }

    /**
     * Creates a routing result for DLT.
     *
     * @param dltTopic the DLT topic
     * @return RoutingResult for DLT
     */
    public static RoutingResult forDlt(String dltTopic) {
        return new RoutingResult(
                dltTopic,
                -1,
                -1,
                0,
                true,
                Instant.now(),
                null
        );
    }

    /**
     * Creates a routing result for DLT with known offset.
     *
     * @param dltTopic the DLT topic
     * @param partition the partition
     * @param offset the offset
     * @return RoutingResult for DLT
     */
    public static RoutingResult forDlt(String dltTopic, int partition, long offset) {
        return new RoutingResult(
                dltTopic,
                partition,
                offset,
                0,
                true,
                Instant.now(),
                null
        );
    }

    /**
     * Creates a copy with updated partition and offset.
     */
    public RoutingResult withPartitionAndOffset(int partition, long offset) {
        return new RoutingResult(
                targetTopic,
                partition,
                offset,
                tier,
                isDlt,
                routedAt,
                scheduledRetryTime
        );
    }

    @Override
    public String toString() {
        if (isDlt) {
            return String.format("RoutingResult[DLT -> %s]", targetTopic);
        }
        return String.format("RoutingResult[Tier-%d -> %s, retryAt=%s]", 
                tier, targetTopic, scheduledRetryTime);
    }
}
