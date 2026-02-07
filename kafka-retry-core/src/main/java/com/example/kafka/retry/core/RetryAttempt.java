package com.example.kafka.retry.core;

import java.time.Instant;
import java.util.Objects;

/**
 * Immutable record capturing details of a single retry attempt.
 * <p>
 * Used to build retry history for debugging and observability.
 *
 * @param attemptNumber sequential attempt number (1-based)
 * @param tier the retry tier where this attempt occurred (0 = main topic)
 * @param timestamp when this attempt was made
 * @param errorType classification of the error that occurred
 * @param errorMessage human-readable error description (truncated)
 * @param exceptionClass fully qualified class name of the exception
 * @param processingDurationMs how long processing took before failure
 */
public record RetryAttempt(
        int attemptNumber,
        int tier,
        Instant timestamp,
        ErrorClassification errorType,
        String errorMessage,
        String exceptionClass,
        long processingDurationMs
) {
    private static final int MAX_ERROR_MESSAGE_LENGTH = 500;

    /**
     * Canonical constructor with validation.
     */
    public RetryAttempt {
        Objects.requireNonNull(timestamp, "timestamp must not be null");
        Objects.requireNonNull(errorType, "errorType must not be null");
        
        if (attemptNumber < 1) {
            throw new IllegalArgumentException("attemptNumber must be >= 1");
        }
        if (tier < 0) {
            throw new IllegalArgumentException("tier must be >= 0");
        }
        if (processingDurationMs < 0) {
            throw new IllegalArgumentException("processingDurationMs must be >= 0");
        }
        
        // Truncate error message if too long
        errorMessage = truncateMessage(errorMessage);
    }

    /**
     * Creates a RetryAttempt from an exception.
     *
     * @param attemptNumber the attempt number
     * @param tier the retry tier
     * @param errorType the error classification
     * @param exception the exception that caused the failure
     * @param processingDurationMs processing duration
     * @return new RetryAttempt instance
     */
    public static RetryAttempt fromException(
            int attemptNumber,
            int tier,
            ErrorClassification errorType,
            Throwable exception,
            long processingDurationMs) {
        
        return new RetryAttempt(
                attemptNumber,
                tier,
                Instant.now(),
                errorType,
                exception != null ? exception.getMessage() : "Unknown error",
                exception != null ? exception.getClass().getName() : "Unknown",
                processingDurationMs
        );
    }

    /**
     * Creates a copy with updated attempt number.
     */
    public RetryAttempt withAttemptNumber(int newAttemptNumber) {
        return new RetryAttempt(
                newAttemptNumber,
                tier,
                timestamp,
                errorType,
                errorMessage,
                exceptionClass,
                processingDurationMs
        );
    }

    private static String truncateMessage(String message) {
        if (message == null) {
            return "No message provided";
        }
        if (message.length() <= MAX_ERROR_MESSAGE_LENGTH) {
            return message;
        }
        return message.substring(0, MAX_ERROR_MESSAGE_LENGTH - 3) + "...";
    }

    /**
     * @return compact string representation for logging
     */
    public String toCompactString() {
        return String.format("[#%d@tier%d|%s|%dms]", 
                attemptNumber, tier, errorType, processingDurationMs);
    }
}
