package com.example.kafka.retry.router;

import com.example.kafka.retry.core.ErrorClassification;
import com.example.kafka.retry.core.ProcessingResult;
import com.example.kafka.retry.core.RetryMetadata;
import com.example.kafka.retry.core.RoutingResult;
import com.example.kafka.retry.delay.DelayStrategy;
import com.example.kafka.retry.header.HeaderCodec;
import com.example.kafka.retry.header.RetryHeaders;
import com.example.kafka.retry.metrics.RetryMetricsRecorder;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.clients.producer.ProducerRecord;
import org.apache.kafka.common.header.Header;
import org.apache.kafka.common.header.Headers;
import org.apache.kafka.common.header.internals.RecordHeader;
import org.apache.kafka.common.header.internals.RecordHeaders;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.kafka.support.SendResult;

import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.time.Instant;
import java.util.concurrent.CompletableFuture;

/**
 * Implementation of {@link RetryRouter} using tiered retry topics.
 * <p>
 * Routes messages to retry topics based on current retry count and tier configuration.
 * Messages that exceed max retries are routed to the Dead Letter Topic (DLT).
 * <p>
 * Topic naming convention:
 * <ul>
 *     <li>Main topic: {@code orders.events}</li>
 *     <li>Retry tier 1: {@code orders.events.retry-1}</li>
 *     <li>Retry tier 2: {@code orders.events.retry-2}</li>
 *     <li>DLT: {@code orders.events.dlt}</li>
 * </ul>
 */
public class TieredRetryRouter implements RetryRouter {

    private static final Logger log = LoggerFactory.getLogger(TieredRetryRouter.class);

    private static final String RETRY_SUFFIX_FORMAT = ".retry-%d";
    private static final String DLT_SUFFIX = ".dlt";

    private final KafkaTemplate<Object, Object> kafkaTemplate;
    private final DelayStrategy delayStrategy;
    private final HeaderCodec headerCodec;
    private final RetryMetricsRecorder metricsRecorder;
    private final String mainTopic;

    public TieredRetryRouter(
            KafkaTemplate<Object, Object> kafkaTemplate,
            DelayStrategy delayStrategy,
            HeaderCodec headerCodec,
            RetryMetricsRecorder metricsRecorder,
            String mainTopic) {
        this.kafkaTemplate = kafkaTemplate;
        this.delayStrategy = delayStrategy;
        this.headerCodec = headerCodec;
        this.metricsRecorder = metricsRecorder;
        this.mainTopic = mainTopic;
    }

    @Override
    public CompletableFuture<RoutingResult> route(
            ConsumerRecord<?, ?> originalRecord,
            RetryMetadata currentMetadata,
            ProcessingResult.Failure failure) {

        ErrorClassification errorType = failure.classification();

        // Check if error is non-retryable - send directly to DLT
        if (!errorType.isRetryable()) {
            log.info("Non-retryable error [{}] for correlation={}, routing to DLT",
                    errorType, currentMetadata.getCorrelationId());
            return routeToDlt(originalRecord, currentMetadata, failure, "NON_RETRYABLE");
        }

        // Check if retries are exhausted
        if (delayStrategy.isExhausted(currentMetadata)) {
            log.info("Retries exhausted for correlation={} (count={}), routing to DLT",
                    currentMetadata.getCorrelationId(), currentMetadata.getRetryCount());
            return routeToDlt(originalRecord, currentMetadata, failure, "MAX_RETRIES_EXHAUSTED");
        }

        // Route to next retry tier
        return routeToRetryTier(originalRecord, currentMetadata, failure);
    }

    private CompletableFuture<RoutingResult> routeToRetryTier(
            ConsumerRecord<?, ?> originalRecord,
            RetryMetadata currentMetadata,
            ProcessingResult.Failure failure) {

        int targetTier = delayStrategy.getTargetTier(currentMetadata);
        Instant nextRetryTime = delayStrategy.calculateNextRetryTime(
                currentMetadata, failure.classification());

        // Create updated metadata
        RetryMetadata updatedMetadata = currentMetadata.forNextRetry(
                failure.exception(),
                failure.classification(),
                nextRetryTime,
                targetTier,
                failure.processingDurationMs()
        );

        String retryTopic = getRetryTopicName(mainTopic, targetTier);

        // Build producer record with updated headers
        ProducerRecord<Object, Object> producerRecord = buildProducerRecord(
                retryTopic,
                originalRecord,
                updatedMetadata
        );

        log.debug("Routing message correlation={} to {} (tier={}, nextRetryTime={})",
                updatedMetadata.getCorrelationId(), retryTopic, targetTier, nextRetryTime);

        RoutingResult pendingResult = RoutingResult.forRetry(retryTopic, targetTier, nextRetryTime);

        return kafkaTemplate.send(producerRecord)
                .thenApply(sendResult -> {
                    RoutingResult result = pendingResult.withPartitionAndOffset(
                            sendResult.getRecordMetadata().partition(),
                            sendResult.getRecordMetadata().offset()
                    );
                    
                    log.info("Message routed to retry topic: {} partition={} offset={} correlation={}",
                            retryTopic,
                            sendResult.getRecordMetadata().partition(),
                            sendResult.getRecordMetadata().offset(),
                            updatedMetadata.getCorrelationId());

                    metricsRecorder.recordRetryRouted(
                            mainTopic,
                            currentMetadata.getCurrentTier(),
                            targetTier,
                            failure.classification()
                    );

                    return result;
                })
                .exceptionally(ex -> {
                    log.error("Failed to route message to retry topic: {} correlation={}",
                            retryTopic, updatedMetadata.getCorrelationId(), ex);
                    throw new RuntimeException("Failed to route to retry topic", ex);
                })
                .toCompletableFuture();
    }

    private CompletableFuture<RoutingResult> routeToDlt(
            ConsumerRecord<?, ?> originalRecord,
            RetryMetadata currentMetadata,
            ProcessingResult.Failure failure,
            String dltReason) {

        String dltTopic = getDltTopicName(mainTopic);

        // Create updated metadata for DLT
        RetryMetadata updatedMetadata = currentMetadata.forNextRetry(
                failure.exception(),
                failure.classification(),
                null, // No next retry time for DLT
                0,
                failure.processingDurationMs()
        );

        // Build producer record with DLT headers
        ProducerRecord<Object, Object> producerRecord = buildDltProducerRecord(
                dltTopic,
                originalRecord,
                updatedMetadata,
                dltReason
        );

        log.debug("Routing message correlation={} to DLT {} (reason={})",
                updatedMetadata.getCorrelationId(), dltTopic, dltReason);

        RoutingResult pendingResult = RoutingResult.forDlt(dltTopic);

        return kafkaTemplate.send(producerRecord)
                .thenApply(sendResult -> {
                    RoutingResult result = pendingResult.withPartitionAndOffset(
                            sendResult.getRecordMetadata().partition(),
                            sendResult.getRecordMetadata().offset()
                    );

                    log.warn("Message routed to DLT: {} partition={} offset={} correlation={} reason={}",
                            dltTopic,
                            sendResult.getRecordMetadata().partition(),
                            sendResult.getRecordMetadata().offset(),
                            updatedMetadata.getCorrelationId(),
                            dltReason);

                    metricsRecorder.recordDltRouted(
                            mainTopic,
                            failure.classification(),
                            updatedMetadata.getRetryCount()
                    );

                    return result;
                })
                .exceptionally(ex -> {
                    log.error("Failed to route message to DLT: {} correlation={}",
                            dltTopic, updatedMetadata.getCorrelationId(), ex);
                    throw new RuntimeException("Failed to route to DLT", ex);
                })
                .toCompletableFuture();
    }

    private ProducerRecord<Object, Object> buildProducerRecord(
            String targetTopic,
            ConsumerRecord<?, ?> originalRecord,
            RetryMetadata metadata) {

        // Merge headers: preserve original non-retry headers, add/update retry headers
        Headers mergedHeaders = headerCodec.mergeHeaders(originalRecord.headers(), metadata);

        // Add retry topic origin header
        RecordHeaders headers = new RecordHeaders();
        for (Header h : mergedHeaders) {
            headers.add(h);
        }
        headers.add(new RecordHeader(
                RetryHeaders.RETRY_TOPIC_ORIGIN,
                originalRecord.topic().getBytes(StandardCharsets.UTF_8)
        ));

        // Preserve original key for partition affinity
        return new ProducerRecord<>(
                targetTopic,
                null, // Let Kafka assign partition based on key
                originalRecord.key(),
                originalRecord.value(),
                headers
        );
    }

    private ProducerRecord<Object, Object> buildDltProducerRecord(
            String dltTopic,
            ConsumerRecord<?, ?> originalRecord,
            RetryMetadata metadata,
            String dltReason) {

        Headers mergedHeaders = headerCodec.mergeHeaders(originalRecord.headers(), metadata);

        RecordHeaders headers = new RecordHeaders();
        for (Header h : mergedHeaders) {
            headers.add(h);
        }

        // Add DLT-specific headers
        headers.add(new RecordHeader(
                RetryHeaders.DLT_REASON,
                dltReason.getBytes(StandardCharsets.UTF_8)
        ));
        headers.add(new RecordHeader(
                RetryHeaders.DLT_TIMESTAMP,
                Instant.now().toString().getBytes(StandardCharsets.UTF_8)
        ));
        headers.add(new RecordHeader(
                RetryHeaders.TOTAL_ATTEMPTS,
                String.valueOf(metadata.getRetryCount() + 1).getBytes(StandardCharsets.UTF_8)
        ));

        // Add total retry duration
        metadata.getTotalRetryDuration().ifPresent(duration ->
                headers.add(new RecordHeader(
                        RetryHeaders.TOTAL_RETRY_DURATION_MS,
                        String.valueOf(duration.toMillis()).getBytes(StandardCharsets.UTF_8)
                ))
        );

        return new ProducerRecord<>(
                dltTopic,
                null,
                originalRecord.key(),
                originalRecord.value(),
                headers
        );
    }

    @Override
    public String getRetryTopicName(String mainTopic, int tier) {
        return mainTopic + String.format(RETRY_SUFFIX_FORMAT, tier);
    }

    @Override
    public String getDltTopicName(String mainTopic) {
        return mainTopic + DLT_SUFFIX;
    }

    @Override
    public boolean isRetryTopic(String topic) {
        return topic != null && topic.matches(".*\\.retry-\\d+$");
    }

    @Override
    public boolean isDltTopic(String topic) {
        return topic != null && topic.endsWith(DLT_SUFFIX);
    }

    @Override
    public String extractMainTopic(String topic) {
        if (topic == null) {
            return null;
        }
        if (isDltTopic(topic)) {
            return topic.substring(0, topic.length() - DLT_SUFFIX.length());
        }
        if (isRetryTopic(topic)) {
            return topic.replaceAll("\\.retry-\\d+$", "");
        }
        return topic;
    }
}
