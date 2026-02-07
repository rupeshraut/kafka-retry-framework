package com.example.kafka.retry.listener;

import com.example.kafka.retry.classifier.ErrorClassifier;
import com.example.kafka.retry.core.RetryMetadata;
import com.example.kafka.retry.header.HeaderCodec;
import com.example.kafka.retry.metrics.RetryMetricsRecorder;
import com.example.kafka.retry.processor.MessageProcessor;
import com.example.kafka.retry.router.RetryRouter;
import org.apache.kafka.clients.consumer.Consumer;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.common.TopicPartition;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.kafka.listener.AcknowledgingConsumerAwareMessageListener;
import org.springframework.kafka.support.Acknowledgment;

import java.time.Duration;
import java.time.Instant;
import java.util.Collections;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.*;

/**
 * Message listener for retry topics that implements delay via partition pause/resume.
 * <p>
 * When a message's scheduled retry time hasn't arrived yet, this listener:
 * <ol>
 *     <li>Pauses the partition</li>
 *     <li>Schedules a resume task for when the delay expires</li>
 *     <li>Returns without acknowledging (message stays at current offset)</li>
 * </ol>
 * <p>
 * Once the delay expires and the partition is resumed, the same message
 * will be polled again and processed normally.
 *
 * @param <K> the key type
 * @param <V> the value type
 */
public class DelayedRetryMessageListener<K, V> 
        implements AcknowledgingConsumerAwareMessageListener<K, V> {

    private static final Logger log = LoggerFactory.getLogger(DelayedRetryMessageListener.class);

    private final RetryAwareMessageListener<K, V> delegateListener;
    private final HeaderCodec headerCodec;
    private final RetryMetricsRecorder metricsRecorder;
    private final ScheduledExecutorService scheduler;
    private final Map<TopicPartition, ScheduledFuture<?>> scheduledResumes;
    private final Map<TopicPartition, Instant> pausedPartitions;
    private final int tierNumber;
    private final Duration configuredDelay;
    private final String mainTopic;

    // Maximum time to wait before processing even if delay hasn't fully elapsed
    // Prevents indefinite blocking if clock skew or other issues
    private final Duration maxWaitTime;

    public DelayedRetryMessageListener(
            MessageProcessor<V> processor,
            ErrorClassifier errorClassifier,
            RetryRouter retryRouter,
            HeaderCodec headerCodec,
            RetryMetricsRecorder metricsRecorder,
            String mainTopic,
            int tierNumber,
            Duration configuredDelay) {
        
        this.delegateListener = new RetryAwareMessageListener<>(
                processor, errorClassifier, retryRouter, headerCodec, metricsRecorder, mainTopic
        );
        this.headerCodec = headerCodec;
        this.metricsRecorder = metricsRecorder;
        this.tierNumber = tierNumber;
        this.configuredDelay = configuredDelay;
        this.mainTopic = mainTopic;
        
        this.scheduler = Executors.newScheduledThreadPool(2, r -> {
            Thread t = new Thread(r, "retry-delay-scheduler-tier-" + tierNumber);
            t.setDaemon(true);
            return t;
        });
        
        this.scheduledResumes = new ConcurrentHashMap<>();
        this.pausedPartitions = new ConcurrentHashMap<>();
        
        // Max wait is 1.5x the configured delay to handle edge cases
        this.maxWaitTime = configuredDelay.multipliedBy(3).dividedBy(2);
    }

    @Override
    public void onMessage(ConsumerRecord<K, V> record, Acknowledgment acknowledgment, 
                          Consumer<?, ?> consumer) {
        
        TopicPartition topicPartition = new TopicPartition(record.topic(), record.partition());

        // Extract retry metadata to get scheduled retry time
        RetryMetadata metadata = headerCodec.decode(record.headers())
                .orElse(null);

        if (metadata == null) {
            log.warn("No retry metadata found for message on retry topic: topic={} " +
                     "partition={} offset={}", record.topic(), record.partition(), record.offset());
            // Process anyway - might be a manual publish to retry topic
            delegateListener.onMessage(record, acknowledgment);
            return;
        }

        Instant nextRetryTime = metadata.getNextRetryTime().orElse(null);
        Instant now = Instant.now();

        // Calculate remaining wait time
        long remainingMs = nextRetryTime != null 
                ? Duration.between(now, nextRetryTime).toMillis() 
                : 0;

        // If delay has elapsed or nearly elapsed (within 100ms), process immediately
        if (remainingMs <= 100) {
            // Record actual delay vs configured
            if (nextRetryTime != null && metadata.getLastFailureTime().isPresent()) {
                Duration actualDelay = Duration.between(metadata.getLastFailureTime().get(), now);
                metricsRecorder.recordActualDelay(mainTopic, tierNumber, configuredDelay, actualDelay);
            }

            // Process the message
            log.debug("Delay elapsed, processing message: correlation={} tier={} " +
                      "scheduledTime={} actualTime={}",
                    metadata.getCorrelationId(), tierNumber, nextRetryTime, now);
            
            delegateListener.onMessage(record, acknowledgment);
            return;
        }

        // Delay hasn't elapsed - need to pause partition
        
        // Cap the wait time
        long waitMs = Math.min(remainingMs, maxWaitTime.toMillis());

        log.debug("Pausing partition for delay: topic={} partition={} correlation={} " +
                  "waitMs={} scheduledRetryTime={}",
                record.topic(), record.partition(), metadata.getCorrelationId(),
                waitMs, nextRetryTime);

        // Pause the partition
        pausePartition(consumer, topicPartition, waitMs);

        // Schedule resume
        scheduleResume(consumer, topicPartition, waitMs);

        // Don't acknowledge - message will be re-polled after resume
        // The consumer will return from this method and continue polling other partitions
    }

    private void pausePartition(Consumer<?, ?> consumer, TopicPartition topicPartition, long waitMs) {
        Set<TopicPartition> paused = consumer.paused();
        if (!paused.contains(topicPartition)) {
            consumer.pause(Collections.singleton(topicPartition));
            pausedPartitions.put(topicPartition, Instant.now());
            metricsRecorder.recordPartitionPause(topicPartition.topic(), 
                    topicPartition.partition(), waitMs);
            log.debug("Paused partition: {}", topicPartition);
        }
    }

    private void scheduleResume(Consumer<?, ?> consumer, TopicPartition topicPartition, long waitMs) {
        // Cancel any existing scheduled resume for this partition
        ScheduledFuture<?> existing = scheduledResumes.get(topicPartition);
        if (existing != null && !existing.isDone()) {
            existing.cancel(false);
        }

        // Schedule new resume
        ScheduledFuture<?> future = scheduler.schedule(() -> {
            try {
                resumePartition(consumer, topicPartition);
            } catch (Exception e) {
                log.error("Error resuming partition: {}", topicPartition, e);
            }
        }, waitMs, TimeUnit.MILLISECONDS);

        scheduledResumes.put(topicPartition, future);
        log.debug("Scheduled resume for partition {} in {}ms", topicPartition, waitMs);
    }

    private void resumePartition(Consumer<?, ?> consumer, TopicPartition topicPartition) {
        Set<TopicPartition> paused = consumer.paused();
        if (paused.contains(topicPartition)) {
            consumer.resume(Collections.singleton(topicPartition));
            
            Instant pausedAt = pausedPartitions.remove(topicPartition);
            if (pausedAt != null) {
                long pauseDuration = Duration.between(pausedAt, Instant.now()).toMillis();
                log.debug("Resumed partition {} after {}ms pause", topicPartition, pauseDuration);
            }
            
            metricsRecorder.recordPartitionResume(topicPartition.topic(), 
                    topicPartition.partition());
        }
        
        scheduledResumes.remove(topicPartition);
    }

    /**
     * Resumes all paused partitions. Call this on container shutdown.
     */
    public void resumeAllPartitions(Consumer<?, ?> consumer) {
        for (TopicPartition tp : pausedPartitions.keySet()) {
            try {
                resumePartition(consumer, tp);
            } catch (Exception e) {
                log.warn("Error resuming partition on shutdown: {}", tp, e);
            }
        }
    }

    /**
     * Shuts down the scheduler. Call this on application shutdown.
     */
    public void shutdown() {
        scheduler.shutdown();
        try {
            if (!scheduler.awaitTermination(10, TimeUnit.SECONDS)) {
                scheduler.shutdownNow();
            }
        } catch (InterruptedException e) {
            scheduler.shutdownNow();
            Thread.currentThread().interrupt();
        }
    }

    /**
     * Gets the current paused partitions for monitoring.
     */
    public Set<TopicPartition> getPausedPartitions() {
        return Collections.unmodifiableSet(pausedPartitions.keySet());
    }

    /**
     * Gets the tier number this listener handles.
     */
    public int getTierNumber() {
        return tierNumber;
    }
}
