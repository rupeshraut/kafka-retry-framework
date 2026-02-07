package com.example.kafka.retry.processor;

import com.example.kafka.retry.core.ErrorClassification;
import com.example.kafka.retry.core.ProcessingResult;
import com.example.kafka.retry.core.RetryMetadata;

/**
 * Interface for processing Kafka messages with retry support.
 * <p>
 * This is the primary interface that application code implements to process
 * messages. The retry framework handles all retry logic, error classification,
 * and routing - the processor only needs to focus on business logic.
 * <p>
 * Example implementation:
 * <pre>{@code
 * @Component
 * public class OrderProcessor implements MessageProcessor<OrderEvent> {
 *
 *     @Override
 *     public ProcessingResult process(OrderEvent order, RetryMetadata metadata) {
 *         long startTime = System.currentTimeMillis();
 *         try {
 *             // Business logic here
 *             orderService.processOrder(order);
 *             return ProcessingResult.success(System.currentTimeMillis() - startTime);
 *         } catch (Exception e) {
 *             return ProcessingResult.failure(e,
 *                     classifyError(e),
 *                     System.currentTimeMillis() - startTime);
 *         }
 *     }
 * }
 * }</pre>
 *
 * @param <T> the message payload type
 */
public interface MessageProcessor<T> {

    /**
     * Processes a message.
     * <p>
     * This method should contain the business logic for processing messages.
     * The framework will handle retry decisions based on the returned result.
     * <p>
     * Implementation notes:
     * <ul>
     *     <li>Should be idempotent - the same message may be processed multiple times</li>
     *     <li>Should return quickly - long-running operations should be async</li>
     *     <li>Should catch exceptions and return appropriate ProcessingResult</li>
     *     <li>Can use metadata to adjust behavior based on retry count</li>
     * </ul>
     *
     * @param payload the message payload (deserialized)
     * @param metadata retry metadata (attempt count, history, etc.)
     * @return the processing result (success, failure, or skip)
     */
    ProcessingResult process(T payload, RetryMetadata metadata);

    /**
     * Classifies an exception for retry decision making.
     * <p>
     * Override this method to provide custom error classification for
     * domain-specific exceptions. The default implementation returns null,
     * which causes the framework to use its default classifier.
     * <p>
     * Example:
     * <pre>{@code
     * @Override
     * public ErrorClassification classifyError(Throwable exception) {
     *     if (exception instanceof PaymentDeclinedException) {
     *         return ErrorClassification.NON_RETRYABLE_BUSINESS_RULE;
     *     }
     *     if (exception instanceof PaymentGatewayException) {
     *         return ErrorClassification.RETRYABLE_SERVICE_UNAVAILABLE;
     *     }
     *     return null; // Let framework decide
     * }
     * }</pre>
     *
     * @param exception the exception to classify
     * @return the classification, or null to use default classification
     */
    default ErrorClassification classifyError(Throwable exception) {
        return null;
    }

    /**
     * Determines if a message should be processed.
     * <p>
     * Override this method to implement message filtering or validation
     * before processing. Returning false causes the message to be skipped
     * without being treated as a failure.
     * <p>
     * Use cases:
     * <ul>
     *     <li>Duplicate detection (check idempotency key)</li>
     *     <li>Message expiration (skip if too old)</li>
     *     <li>Feature flags (skip certain message types)</li>
     *     <li>Pre-validation before processing</li>
     * </ul>
     *
     * @param payload the message payload
     * @param metadata retry metadata
     * @return true to process, false to skip
     */
    default boolean shouldProcess(T payload, RetryMetadata metadata) {
        return true;
    }

    /**
     * Returns the reason for skipping a message when {@link #shouldProcess}
     * returns false.
     * <p>
     * Override this to provide meaningful skip reasons for observability.
     *
     * @param payload the message payload
     * @param metadata retry metadata
     * @return the reason for skipping
     */
    default String getSkipReason(T payload, RetryMetadata metadata) {
        return "Skipped by shouldProcess check";
    }

    /**
     * Called before processing begins.
     * <p>
     * Override for setup operations like MDC population or metric timers.
     *
     * @param payload the message payload
     * @param metadata retry metadata
     */
    default void beforeProcess(T payload, RetryMetadata metadata) {
        // No-op by default
    }

    /**
     * Called after processing completes (success or failure).
     * <p>
     * Override for cleanup operations like MDC clearing.
     * This is called in a finally block, so it will run even if
     * processing throws an uncaught exception.
     *
     * @param payload the message payload
     * @param metadata retry metadata
     * @param result the processing result (may be null if uncaught exception)
     */
    default void afterProcess(T payload, RetryMetadata metadata, ProcessingResult result) {
        // No-op by default
    }

    /**
     * Returns the processor name for logging and metrics.
     * <p>
     * Override to provide a meaningful name.
     *
     * @return the processor name
     */
    default String getProcessorName() {
        return getClass().getSimpleName();
    }

    /**
     * Returns the maximum processing time before considering it a timeout.
     * <p>
     * Override to set custom timeout per processor. The framework may
     * use this for logging warnings about slow processing.
     *
     * @return timeout in milliseconds, or -1 for no limit
     */
    default long getProcessingTimeoutMs() {
        return -1;
    }
}
