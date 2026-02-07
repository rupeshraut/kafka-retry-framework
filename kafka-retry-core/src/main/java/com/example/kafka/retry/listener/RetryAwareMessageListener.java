package com.example.kafka.retry.listener;

import com.example.kafka.retry.classifier.ErrorClassifier;
import com.example.kafka.retry.core.ErrorClassification;
import com.example.kafka.retry.core.ProcessingResult;
import com.example.kafka.retry.core.RetryMetadata;
import com.example.kafka.retry.header.HeaderCodec;
import com.example.kafka.retry.metrics.RetryMetricsRecorder;
import com.example.kafka.retry.processor.MessageProcessor;
import com.example.kafka.retry.router.RetryRouter;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.slf4j.MDC;
import org.springframework.kafka.listener.AcknowledgingMessageListener;
import org.springframework.kafka.support.Acknowledgment;
import org.springframework.kafka.support.serializer.DeserializationException;

import java.time.Duration;
import java.time.Instant;
import java.util.function.Function;

/**
 * Message listener that wraps a {@link MessageProcessor} with retry awareness.
 * <p>
 * This listener:
 * <ul>
 *     <li>Extracts or creates RetryMetadata from message headers</li>
 *     <li>Delegates processing to the MessageProcessor</li>
 *     <li>Handles failures by routing to retry topics or DLT</li>
 *     <li>Records metrics for observability</li>
 *     <li>Populates MDC for logging context</li>
 * </ul>
 *
 * @param <K> the key type
 * @param <V> the value type
 */
public class RetryAwareMessageListener<K, V> implements AcknowledgingMessageListener<K, V> {

    private static final Logger log = LoggerFactory.getLogger(RetryAwareMessageListener.class);

    private static final String MDC_CORRELATION_ID = "correlationId";
    private static final String MDC_TOPIC = "topic";
    private static final String MDC_PARTITION = "partition";
    private static final String MDC_OFFSET = "offset";
    private static final String MDC_RETRY_COUNT = "retryCount";

    private final MessageProcessor<V> processor;
    private final ErrorClassifier errorClassifier;
    private final RetryRouter retryRouter;
    private final HeaderCodec headerCodec;
    private final RetryMetricsRecorder metricsRecorder;
    private final Function<ConsumerRecord<K, V>, V> valueExtractor;
    private final String mainTopic;

    public RetryAwareMessageListener(
            MessageProcessor<V> processor,
            ErrorClassifier errorClassifier,
            RetryRouter retryRouter,
            HeaderCodec headerCodec,
            RetryMetricsRecorder metricsRecorder,
            String mainTopic) {
        this(processor, errorClassifier, retryRouter, headerCodec, metricsRecorder, 
             mainTopic, ConsumerRecord::value);
    }

    public RetryAwareMessageListener(
            MessageProcessor<V> processor,
            ErrorClassifier errorClassifier,
            RetryRouter retryRouter,
            HeaderCodec headerCodec,
            RetryMetricsRecorder metricsRecorder,
            String mainTopic,
            Function<ConsumerRecord<K, V>, V> valueExtractor) {
        this.processor = processor;
        this.errorClassifier = errorClassifier;
        this.retryRouter = retryRouter;
        this.headerCodec = headerCodec;
        this.metricsRecorder = metricsRecorder;
        this.mainTopic = mainTopic;
        this.valueExtractor = valueExtractor;
    }

    @Override
    public void onMessage(ConsumerRecord<K, V> record, Acknowledgment acknowledgment) {
        RetryMetadata metadata = null;
        ProcessingResult result = null;
        long startTime = System.currentTimeMillis();

        try {
            // Extract or create retry metadata
            metadata = extractOrCreateMetadata(record);
            
            // Set MDC context for logging
            setMdcContext(record, metadata);
            
            // Record message received
            metricsRecorder.recordMessageReceived(mainTopic, metadata.getCurrentTier());
            
            // Log message receipt
            if (metadata.isFirstAttempt()) {
                log.debug("Processing message: topic={} partition={} offset={} correlation={}",
                        record.topic(), record.partition(), record.offset(), 
                        metadata.getCorrelationId());
            } else {
                log.debug("Processing retry message: topic={} partition={} offset={} " +
                          "correlation={} retryCount={} tier={}",
                        record.topic(), record.partition(), record.offset(),
                        metadata.getCorrelationId(), metadata.getRetryCount(), 
                        metadata.getCurrentTier());
            }

            // Extract payload
            V payload;
            try {
                payload = valueExtractor.apply(record);
            } catch (Exception e) {
                log.error("Failed to extract payload: correlation={}", 
                        metadata.getCorrelationId(), e);
                result = ProcessingResult.failure(e, 
                        ErrorClassification.NON_RETRYABLE_DESERIALIZATION,
                        System.currentTimeMillis() - startTime);
                handleFailure(record, metadata, (ProcessingResult.Failure) result, acknowledgment);
                return;
            }

            // Check if message should be processed
            if (!processor.shouldProcess(payload, metadata)) {
                String skipReason = processor.getSkipReason(payload, metadata);
                result = ProcessingResult.skip(skipReason, System.currentTimeMillis() - startTime);
                log.info("Skipping message: correlation={} reason={}", 
                        metadata.getCorrelationId(), skipReason);
                metricsRecorder.recordProcessingResult(mainTopic, metadata.getCurrentTier(), result);
                acknowledgment.acknowledge();
                return;
            }

            // Process the message
            try {
                processor.beforeProcess(payload, metadata);
                result = processor.process(payload, metadata);
            } catch (Exception e) {
                // Processor threw an exception instead of returning a Failure
                log.error("Processor threw exception: correlation={}", 
                        metadata.getCorrelationId(), e);
                ErrorClassification classification = classifyError(e);
                result = ProcessingResult.failure(e, classification, 
                        System.currentTimeMillis() - startTime);
            } finally {
                processor.afterProcess(payload, metadata, result);
            }

            // Handle result
            switch (result) {
                case ProcessingResult.Success success -> {
                    handleSuccess(record, metadata, success, acknowledgment);
                }
                case ProcessingResult.Failure failure -> {
                    handleFailure(record, metadata, failure, acknowledgment);
                }
                case ProcessingResult.Skip skip -> {
                    // Already handled above, but included for exhaustiveness
                    metricsRecorder.recordProcessingResult(mainTopic, metadata.getCurrentTier(), skip);
                    acknowledgment.acknowledge();
                }
            }

        } catch (Exception e) {
            // Unexpected error in listener itself
            log.error("Unexpected error in listener: topic={} partition={} offset={}",
                    record.topic(), record.partition(), record.offset(), e);
            
            if (metadata != null && result == null) {
                ErrorClassification classification = ErrorClassification.UNKNOWN;
                result = ProcessingResult.failure(e, classification, 
                        System.currentTimeMillis() - startTime);
                handleFailure(record, metadata, (ProcessingResult.Failure) result, acknowledgment);
            } else {
                // Can't recover - throw to let container handle
                throw new RuntimeException("Failed to process message", e);
            }
        } finally {
            clearMdcContext();
        }
    }

    private RetryMetadata extractOrCreateMetadata(ConsumerRecord<K, V> record) {
        return headerCodec.decode(record.headers())
                .orElseGet(() -> RetryMetadata.forFirstAttempt(
                        retryRouter.extractMainTopic(record.topic()),
                        record.partition(),
                        record.offset(),
                        record.timestamp() > 0 ? Instant.ofEpochMilli(record.timestamp()) : Instant.now(),
                        record.key() != null ? record.key().toString().getBytes() : null
                ));
    }

    private void handleSuccess(ConsumerRecord<K, V> record, RetryMetadata metadata,
                               ProcessingResult.Success success, Acknowledgment acknowledgment) {
        log.info("Message processed successfully: correlation={} duration={}ms retryCount={}",
                metadata.getCorrelationId(), success.processingDurationMs(), 
                metadata.getRetryCount());

        metricsRecorder.recordProcessingResult(mainTopic, metadata.getCurrentTier(), success);

        // Record total retry duration if this was a retry
        if (!metadata.isFirstAttempt()) {
            metadata.getTotalRetryDuration().ifPresent(duration ->
                    metricsRecorder.recordTotalRetryDuration(mainTopic, "success", duration));
        }

        // Record message age
        metadata.getOriginalTimestamp().ifPresent(originalTs -> {
            Duration age = Duration.between(originalTs, Instant.now());
            metricsRecorder.recordMessageAge(mainTopic, metadata.getCurrentTier(), age);
        });

        acknowledgment.acknowledge();
    }

    private void handleFailure(ConsumerRecord<K, V> record, RetryMetadata metadata,
                               ProcessingResult.Failure failure, Acknowledgment acknowledgment) {
        log.warn("Message processing failed: correlation={} error={} classification={} " +
                 "retryCount={} duration={}ms",
                metadata.getCorrelationId(), failure.message(), failure.classification(),
                metadata.getRetryCount(), failure.processingDurationMs());

        metricsRecorder.recordProcessingResult(mainTopic, metadata.getCurrentTier(), failure);

        // Route to retry topic or DLT
        try {
            retryRouter.route(record, metadata, failure)
                    .whenComplete((routingResult, ex) -> {
                        if (ex != null) {
                            log.error("Failed to route message: correlation={}",
                                    metadata.getCorrelationId(), ex);
                            // Don't acknowledge - will be redelivered
                        } else {
                            log.debug("Message routed: {} correlation={}",
                                    routingResult, metadata.getCorrelationId());
                            acknowledgment.acknowledge();
                        }
                    })
                    .join(); // Block to ensure routing completes before acknowledging
        } catch (Exception e) {
            log.error("Error during routing: correlation={}", metadata.getCorrelationId(), e);
            // Don't acknowledge - message will be redelivered
            throw new RuntimeException("Failed to route message", e);
        }
    }

    private ErrorClassification classifyError(Throwable exception) {
        // First try processor's custom classification
        ErrorClassification custom = processor.classifyError(exception);
        if (custom != null) {
            return custom;
        }
        // Fall back to default classifier
        return errorClassifier.classify(exception);
    }

    private void setMdcContext(ConsumerRecord<K, V> record, RetryMetadata metadata) {
        MDC.put(MDC_CORRELATION_ID, metadata.getCorrelationId());
        MDC.put(MDC_TOPIC, record.topic());
        MDC.put(MDC_PARTITION, String.valueOf(record.partition()));
        MDC.put(MDC_OFFSET, String.valueOf(record.offset()));
        MDC.put(MDC_RETRY_COUNT, String.valueOf(metadata.getRetryCount()));
    }

    private void clearMdcContext() {
        MDC.remove(MDC_CORRELATION_ID);
        MDC.remove(MDC_TOPIC);
        MDC.remove(MDC_PARTITION);
        MDC.remove(MDC_OFFSET);
        MDC.remove(MDC_RETRY_COUNT);
    }
}
