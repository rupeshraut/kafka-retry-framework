package com.example.kafka.retry.metrics;

import com.example.kafka.retry.core.ErrorClassification;
import com.example.kafka.retry.core.ProcessingResult;
import io.micrometer.core.instrument.*;

import java.time.Duration;
import java.util.concurrent.TimeUnit;

/**
 * Records metrics for the retry framework using Micrometer.
 * <p>
 * Metrics recorded:
 * <ul>
 *     <li>kafka.retry.messages.received - Counter of messages received per tier</li>
 *     <li>kafka.retry.messages.processed - Counter of processed messages by outcome</li>
 *     <li>kafka.retry.messages.routed - Counter of messages routed to retry/DLT</li>
 *     <li>kafka.retry.processing.duration - Timer for processing duration</li>
 *     <li>kafka.retry.delay.actual - Timer for actual delay experienced</li>
 *     <li>kafka.retry.dlt.received - Counter of messages landing in DLT</li>
 * </ul>
 */
public class RetryMetricsRecorder {

    private static final String PREFIX = "kafka.retry.";

    private final MeterRegistry registry;

    public RetryMetricsRecorder(MeterRegistry registry) {
        this.registry = registry;
    }

    /**
     * Records a message received for processing.
     *
     * @param topic the topic name
     * @param tier the retry tier (0 for main topic)
     */
    public void recordMessageReceived(String topic, int tier) {
        Counter.builder(PREFIX + "messages.received")
                .tag("topic", topic)
                .tag("tier", String.valueOf(tier))
                .register(registry)
                .increment();
    }

    /**
     * Records a message processing result.
     *
     * @param topic the topic name
     * @param tier the retry tier
     * @param result the processing result
     */
    public void recordProcessingResult(String topic, int tier, ProcessingResult result) {
        String outcome = switch (result) {
            case ProcessingResult.Success s -> "success";
            case ProcessingResult.Failure f -> "failure";
            case ProcessingResult.Skip s -> "skipped";
        };

        Counter.builder(PREFIX + "messages.processed")
                .tag("topic", topic)
                .tag("tier", String.valueOf(tier))
                .tag("outcome", outcome)
                .register(registry)
                .increment();

        // Record processing duration
        Timer.builder(PREFIX + "processing.duration")
                .tag("topic", topic)
                .tag("tier", String.valueOf(tier))
                .tag("outcome", outcome)
                .register(registry)
                .record(result.processingDurationMs(), TimeUnit.MILLISECONDS);

        // Record error type for failures
        if (result instanceof ProcessingResult.Failure failure) {
            Counter.builder(PREFIX + "messages.failed")
                    .tag("topic", topic)
                    .tag("tier", String.valueOf(tier))
                    .tag("error_type", failure.classification().name())
                    .register(registry)
                    .increment();
        }
    }

    /**
     * Records a message routed to a retry tier.
     *
     * @param topic the main topic name
     * @param sourceTier the tier the message came from
     * @param targetTier the tier the message is routed to
     * @param errorType the error classification
     */
    public void recordRetryRouted(String topic, int sourceTier, int targetTier, 
                                   ErrorClassification errorType) {
        Counter.builder(PREFIX + "messages.routed")
                .tag("topic", topic)
                .tag("source_tier", String.valueOf(sourceTier))
                .tag("target_tier", String.valueOf(targetTier))
                .tag("error_type", errorType.name())
                .register(registry)
                .increment();
    }

    /**
     * Records a message routed to DLT.
     *
     * @param topic the main topic name
     * @param errorType the final error classification
     * @param totalAttempts total number of attempts before DLT
     */
    public void recordDltRouted(String topic, ErrorClassification errorType, int totalAttempts) {
        Counter.builder(PREFIX + "dlt.received")
                .tag("topic", topic)
                .tag("error_type", errorType.name())
                .register(registry)
                .increment();

        // Record total attempts distribution
        DistributionSummary.builder(PREFIX + "dlt.total_attempts")
                .tag("topic", topic)
                .register(registry)
                .record(totalAttempts);
    }

    /**
     * Records actual delay experienced (for observing delay accuracy).
     *
     * @param topic the topic name
     * @param tier the retry tier
     * @param scheduledDelay the scheduled delay
     * @param actualDelay the actual delay experienced
     */
    public void recordActualDelay(String topic, int tier, Duration scheduledDelay, Duration actualDelay) {
        Timer.builder(PREFIX + "delay.actual")
                .tag("topic", topic)
                .tag("tier", String.valueOf(tier))
                .register(registry)
                .record(actualDelay);

        // Record delay drift (actual - scheduled)
        long driftMs = actualDelay.toMillis() - scheduledDelay.toMillis();
        DistributionSummary.builder(PREFIX + "delay.drift")
                .tag("topic", topic)
                .tag("tier", String.valueOf(tier))
                .register(registry)
                .record(driftMs);
    }

    /**
     * Records a partition pause event.
     *
     * @param topic the topic name
     * @param partition the partition number
     * @param pauseDurationMs how long the partition will be paused
     */
    public void recordPartitionPause(String topic, int partition, long pauseDurationMs) {
        Counter.builder(PREFIX + "partition.paused")
                .tag("topic", topic)
                .tag("partition", String.valueOf(partition))
                .register(registry)
                .increment();

        DistributionSummary.builder(PREFIX + "partition.pause_duration")
                .tag("topic", topic)
                .register(registry)
                .record(pauseDurationMs);
    }

    /**
     * Records a partition resume event.
     *
     * @param topic the topic name
     * @param partition the partition number
     */
    public void recordPartitionResume(String topic, int partition) {
        Counter.builder(PREFIX + "partition.resumed")
                .tag("topic", topic)
                .tag("partition", String.valueOf(partition))
                .register(registry)
                .increment();
    }

    /**
     * Records a message replay from DLT.
     *
     * @param topic the main topic name
     * @param replayReason the reason for replay
     */
    public void recordDltReplay(String topic, String replayReason) {
        Counter.builder(PREFIX + "dlt.replayed")
                .tag("topic", topic)
                .tag("reason", replayReason)
                .register(registry)
                .increment();
    }

    /**
     * Records message age (time since original publish).
     *
     * @param topic the topic name
     * @param tier the retry tier
     * @param age the message age
     */
    public void recordMessageAge(String topic, int tier, Duration age) {
        Timer.builder(PREFIX + "message.age")
                .tag("topic", topic)
                .tag("tier", String.valueOf(tier))
                .register(registry)
                .record(age);
    }

    /**
     * Records total retry duration when message completes (success or DLT).
     *
     * @param topic the topic name
     * @param outcome "success" or "dlt"
     * @param totalDuration total time from first failure
     */
    public void recordTotalRetryDuration(String topic, String outcome, Duration totalDuration) {
        Timer.builder(PREFIX + "total.duration")
                .tag("topic", topic)
                .tag("outcome", outcome)
                .register(registry)
                .record(totalDuration);
    }

    /**
     * Creates and registers a gauge for retry tier depth.
     *
     * @param topic the topic name
     * @param tier the retry tier
     * @param depthSupplier supplier for current depth
     */
    public void registerTierDepthGauge(String topic, int tier, 
                                        java.util.function.Supplier<Number> depthSupplier) {
        Gauge.builder(PREFIX + "tier.depth", depthSupplier)
                .tag("topic", topic)
                .tag("tier", String.valueOf(tier))
                .register(registry);
    }

    /**
     * Creates a no-op recorder for testing.
     */
    public static RetryMetricsRecorder noOp() {
        return new RetryMetricsRecorder(new io.micrometer.core.instrument.simple.SimpleMeterRegistry());
    }
}
