package com.example.kafka.retry.header;

/**
 * Constants for all Kafka headers used by the retry framework.
 * <p>
 * All headers use the "x-retry-" prefix to avoid conflicts with
 * application headers. Header values are stored as UTF-8 encoded strings.
 */
public final class RetryHeaders {

    private RetryHeaders() {
        // Constants class
    }

    // ========== Prefix ==========
    
    public static final String PREFIX = "x-retry-";

    // ========== Identity & Tracing ==========
    
    /**
     * Unique correlation ID for tracking a message through retries.
     */
    public static final String CORRELATION_ID = PREFIX + "correlation-id";
    
    /**
     * Distributed trace ID (e.g., from OpenTelemetry).
     */
    public static final String TRACE_ID = PREFIX + "trace-id";
    
    /**
     * Distributed span ID.
     */
    public static final String SPAN_ID = PREFIX + "span-id";
    
    /**
     * Idempotency key for deduplication.
     */
    public static final String IDEMPOTENCY_KEY = PREFIX + "idempotency-key";

    // ========== Original Message Location ==========
    
    /**
     * The original topic where the message was first published.
     */
    public static final String ORIGINAL_TOPIC = PREFIX + "original-topic";
    
    /**
     * The original partition.
     */
    public static final String ORIGINAL_PARTITION = PREFIX + "original-partition";
    
    /**
     * The original offset.
     */
    public static final String ORIGINAL_OFFSET = PREFIX + "original-offset";
    
    /**
     * The original message timestamp (ISO-8601).
     */
    public static final String ORIGINAL_TIMESTAMP = PREFIX + "original-timestamp";

    // ========== Retry State ==========
    
    /**
     * Current retry count (0 for first attempt).
     */
    public static final String RETRY_COUNT = PREFIX + "retry-count";
    
    /**
     * Current retry tier (0 for main topic).
     */
    public static final String CURRENT_TIER = PREFIX + "current-tier";
    
    /**
     * Timestamp of first failure (ISO-8601).
     */
    public static final String FIRST_FAILURE_TIME = PREFIX + "first-failure-time";
    
    /**
     * Timestamp of most recent failure (ISO-8601).
     */
    public static final String LAST_FAILURE_TIME = PREFIX + "last-failure-time";
    
    /**
     * Scheduled time for next retry attempt (ISO-8601).
     */
    public static final String NEXT_RETRY_TIME = PREFIX + "next-retry-time";
    
    /**
     * JSON-encoded retry history (compact format).
     */
    public static final String RETRY_HISTORY = PREFIX + "retry-history";

    // ========== Error Information ==========
    
    /**
     * Classification of the last error (enum name).
     */
    public static final String LAST_ERROR_TYPE = PREFIX + "last-error-type";
    
    /**
     * Human-readable last error message.
     */
    public static final String LAST_ERROR_MESSAGE = PREFIX + "last-error-message";
    
    /**
     * Fully qualified class name of last exception.
     */
    public static final String LAST_EXCEPTION_CLASS = PREFIX + "last-exception-class";

    // ========== DLT Information ==========
    
    /**
     * Reason for landing in DLT.
     */
    public static final String DLT_REASON = PREFIX + "dlt-reason";
    
    /**
     * Timestamp when message arrived in DLT (ISO-8601).
     */
    public static final String DLT_TIMESTAMP = PREFIX + "dlt-timestamp";
    
    /**
     * Total number of retry attempts before DLT.
     */
    public static final String TOTAL_ATTEMPTS = PREFIX + "total-attempts";
    
    /**
     * Total retry duration in milliseconds.
     */
    public static final String TOTAL_RETRY_DURATION_MS = PREFIX + "total-retry-duration-ms";

    // ========== Replay Information ==========
    
    /**
     * Unique ID for a replay operation.
     */
    public static final String REPLAY_ID = PREFIX + "replay-id";
    
    /**
     * Timestamp of replay (ISO-8601).
     */
    public static final String REPLAY_TIMESTAMP = PREFIX + "replay-timestamp";
    
    /**
     * Reason for replay (manual, auto, fix-deployed, etc.).
     */
    public static final String REPLAY_REASON = PREFIX + "replay-reason";
    
    /**
     * User/system that initiated the replay.
     */
    public static final String REPLAY_BY = PREFIX + "replay-by";
    
    /**
     * Original DLT offset (for traceability).
     */
    public static final String ORIGINAL_DLT_OFFSET = PREFIX + "original-dlt-offset";

    // ========== Processing Information ==========
    
    /**
     * The retry topic the message came from (for tracing).
     */
    public static final String RETRY_TOPIC_ORIGIN = PREFIX + "topic-origin";
    
    /**
     * Consumer group that processed/failed the message.
     */
    public static final String CONSUMER_GROUP = PREFIX + "consumer-group";
    
    /**
     * Instance ID of the consumer that processed the message.
     */
    public static final String CONSUMER_INSTANCE = PREFIX + "consumer-instance";

    // ========== Utility Methods ==========

    /**
     * Checks if a header name belongs to the retry framework.
     *
     * @param headerName the header name to check
     * @return true if this is a retry framework header
     */
    public static boolean isRetryHeader(String headerName) {
        return headerName != null && headerName.startsWith(PREFIX);
    }

    /**
     * Creates a custom retry header with the standard prefix.
     *
     * @param name the header name (without prefix)
     * @return the full header name with prefix
     */
    public static String custom(String name) {
        return PREFIX + name;
    }
}
