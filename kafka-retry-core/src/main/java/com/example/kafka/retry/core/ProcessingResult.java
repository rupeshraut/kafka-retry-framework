package com.example.kafka.retry.core;

import java.time.Instant;
import java.util.Objects;
import java.util.Optional;

/**
 * Sealed interface representing the outcome of processing a message.
 * <p>
 * Uses Java 17 sealed types to ensure exhaustive handling of all outcomes:
 * <ul>
 *     <li>{@link Success} - Message processed successfully</li>
 *     <li>{@link Failure} - Message processing failed (may be retryable)</li>
 *     <li>{@link Skip} - Message intentionally skipped</li>
 * </ul>
 */
public sealed interface ProcessingResult 
        permits ProcessingResult.Success, 
                ProcessingResult.Failure, 
                ProcessingResult.Skip {

    /**
     * @return processing duration in milliseconds
     */
    long processingDurationMs();

    /**
     * @return true if processing was successful
     */
    default boolean isSuccess() {
        return this instanceof Success;
    }

    /**
     * @return true if processing failed
     */
    default boolean isFailure() {
        return this instanceof Failure;
    }

    /**
     * @return true if message was skipped
     */
    default boolean isSkipped() {
        return this instanceof Skip;
    }

    /**
     * @return this result as a Failure, or empty if not a failure
     */
    default Optional<Failure> asFailure() {
        return this instanceof Failure f ? Optional.of(f) : Optional.empty();
    }

    // ========== Factory Methods ==========

    /**
     * Creates a success result.
     *
     * @param processingDurationMs how long processing took
     * @return Success result
     */
    static Success success(long processingDurationMs) {
        return new Success(Instant.now(), processingDurationMs);
    }

    /**
     * Creates a success result with custom data.
     *
     * @param processingDurationMs how long processing took
     * @param resultData optional result data for downstream processing
     * @return Success result
     */
    static Success success(long processingDurationMs, Object resultData) {
        return new Success(Instant.now(), processingDurationMs, resultData);
    }

    /**
     * Creates a failure result.
     *
     * @param exception the exception that caused the failure
     * @param classification error classification for retry decision
     * @param processingDurationMs how long processing took before failure
     * @return Failure result
     */
    static Failure failure(Throwable exception, ErrorClassification classification, 
                          long processingDurationMs) {
        return new Failure(exception, classification, 
                exception.getMessage(), processingDurationMs);
    }

    /**
     * Creates a failure result with custom message.
     *
     * @param exception the exception that caused the failure
     * @param classification error classification for retry decision
     * @param message custom error message
     * @param processingDurationMs how long processing took before failure
     * @return Failure result
     */
    static Failure failure(Throwable exception, ErrorClassification classification,
                          String message, long processingDurationMs) {
        return new Failure(exception, classification, message, processingDurationMs);
    }

    /**
     * Creates a skip result.
     *
     * @param reason why the message was skipped
     * @return Skip result
     */
    static Skip skip(String reason) {
        return new Skip(reason, 0);
    }

    /**
     * Creates a skip result with duration.
     *
     * @param reason why the message was skipped
     * @param processingDurationMs time spent before deciding to skip
     * @return Skip result
     */
    static Skip skip(String reason, long processingDurationMs) {
        return new Skip(reason, processingDurationMs);
    }

    // ========== Result Types ==========

    /**
     * Represents successful processing of a message.
     *
     * @param processedAt when processing completed
     * @param processingDurationMs how long processing took
     * @param resultData optional result data
     */
    record Success(
            Instant processedAt,
            long processingDurationMs,
            Object resultData
    ) implements ProcessingResult {

        public Success {
            Objects.requireNonNull(processedAt, "processedAt must not be null");
            if (processingDurationMs < 0) {
                throw new IllegalArgumentException("processingDurationMs must be >= 0");
            }
        }

        public Success(Instant processedAt, long processingDurationMs) {
            this(processedAt, processingDurationMs, null);
        }

        /**
         * @return the result data if present
         */
        public Optional<Object> getResultData() {
            return Optional.ofNullable(resultData);
        }

        @Override
        public String toString() {
            return String.format("Success[duration=%dms]", processingDurationMs);
        }
    }

    /**
     * Represents a failed processing attempt.
     *
     * @param exception the exception that caused the failure
     * @param classification error classification for retry decision
     * @param message human-readable error message
     * @param processingDurationMs how long processing took before failure
     */
    record Failure(
            Throwable exception,
            ErrorClassification classification,
            String message,
            long processingDurationMs
    ) implements ProcessingResult {

        public Failure {
            Objects.requireNonNull(classification, "classification must not be null");
            if (processingDurationMs < 0) {
                throw new IllegalArgumentException("processingDurationMs must be >= 0");
            }
            if (message == null && exception != null) {
                message = exception.getMessage();
            }
            if (message == null) {
                message = "Unknown error";
            }
        }

        /**
         * @return true if this failure should be retried
         */
        public boolean isRetryable() {
            return classification.isRetryable();
        }

        /**
         * @return true if this is a permanent failure
         */
        public boolean isPermanent() {
            return classification.isPermanent();
        }

        /**
         * @return true if this might be a poison pill
         */
        public boolean isPoisonPill() {
            return classification.isPoisonPill();
        }

        /**
         * @return the exception class name
         */
        public String getExceptionClass() {
            return exception != null ? exception.getClass().getName() : "Unknown";
        }

        /**
         * @return root cause of the exception chain
         */
        public Throwable getRootCause() {
            if (exception == null) {
                return null;
            }
            Throwable cause = exception;
            while (cause.getCause() != null && cause.getCause() != cause) {
                cause = cause.getCause();
            }
            return cause;
        }

        @Override
        public String toString() {
            return String.format("Failure[%s|%s|duration=%dms]", 
                    classification, getExceptionClass(), processingDurationMs);
        }
    }

    /**
     * Represents an intentionally skipped message.
     * <p>
     * Used when a message should not be processed but also should not
     * be treated as a failure (e.g., duplicate detection, message filtering).
     *
     * @param reason why the message was skipped
     * @param processingDurationMs time spent before deciding to skip
     */
    record Skip(
            String reason,
            long processingDurationMs
    ) implements ProcessingResult {

        public Skip {
            Objects.requireNonNull(reason, "reason must not be null");
            if (processingDurationMs < 0) {
                throw new IllegalArgumentException("processingDurationMs must be >= 0");
            }
        }

        @Override
        public String toString() {
            return String.format("Skip[%s]", reason);
        }
    }
}
