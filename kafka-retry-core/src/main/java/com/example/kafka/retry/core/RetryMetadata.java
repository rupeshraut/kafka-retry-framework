package com.example.kafka.retry.core;

import java.time.Duration;
import java.time.Instant;
import java.util.ArrayList;
import java.util.Collections;
import java.util.List;
import java.util.Objects;
import java.util.Optional;
import java.util.UUID;

/**
 * Immutable metadata object tracking the complete retry state of a message.
 * <p>
 * This is the core domain object that flows through the retry framework,
 * capturing everything needed for retry decisions, routing, and observability.
 * <p>
 * Thread-safe and immutable - all mutations return new instances.
 */
public final class RetryMetadata {

    // ========== Identity & Tracing ==========
    private final String correlationId;
    private final String traceId;
    private final String spanId;
    private final String idempotencyKey;

    // ========== Original Message Location ==========
    private final String originalTopic;
    private final int originalPartition;
    private final long originalOffset;
    private final Instant originalTimestamp;
    private final byte[] originalKey;

    // ========== Retry State ==========
    private final int retryCount;
    private final int currentTier;
    private final Instant firstFailureTime;
    private final Instant lastFailureTime;
    private final Instant nextRetryTime;
    private final List<RetryAttempt> retryHistory;

    // ========== Last Error Information ==========
    private final ErrorClassification lastErrorType;
    private final String lastErrorMessage;
    private final String lastExceptionClass;

    // ========== Replay Information (if replayed from DLT) ==========
    private final String replayId;
    private final Instant replayTimestamp;
    private final String replayReason;

    private RetryMetadata(Builder builder) {
        this.correlationId = builder.correlationId;
        this.traceId = builder.traceId;
        this.spanId = builder.spanId;
        this.idempotencyKey = builder.idempotencyKey;
        this.originalTopic = builder.originalTopic;
        this.originalPartition = builder.originalPartition;
        this.originalOffset = builder.originalOffset;
        this.originalTimestamp = builder.originalTimestamp;
        this.originalKey = builder.originalKey != null ? builder.originalKey.clone() : null;
        this.retryCount = builder.retryCount;
        this.currentTier = builder.currentTier;
        this.firstFailureTime = builder.firstFailureTime;
        this.lastFailureTime = builder.lastFailureTime;
        this.nextRetryTime = builder.nextRetryTime;
        this.retryHistory = builder.retryHistory != null 
                ? Collections.unmodifiableList(new ArrayList<>(builder.retryHistory))
                : Collections.emptyList();
        this.lastErrorType = builder.lastErrorType;
        this.lastErrorMessage = builder.lastErrorMessage;
        this.lastExceptionClass = builder.lastExceptionClass;
        this.replayId = builder.replayId;
        this.replayTimestamp = builder.replayTimestamp;
        this.replayReason = builder.replayReason;
    }

    /**
     * Creates initial metadata for a message being processed for the first time.
     *
     * @param topic the topic name
     * @param partition the partition number
     * @param offset the offset
     * @param timestamp the message timestamp
     * @param key the message key (may be null)
     * @return new RetryMetadata for first attempt
     */
    public static RetryMetadata forFirstAttempt(
            String topic,
            int partition,
            long offset,
            Instant timestamp,
            byte[] key) {
        
        return builder()
                .correlationId(UUID.randomUUID().toString())
                .originalTopic(topic)
                .originalPartition(partition)
                .originalOffset(offset)
                .originalTimestamp(timestamp)
                .originalKey(key)
                .retryCount(0)
                .currentTier(0)
                .build();
    }

    /**
     * Creates metadata indicating a retry is needed.
     * <p>
     * This method creates a new immutable instance with updated retry state.
     *
     * @param error the error that caused the failure
     * @param nextRetryTime when the next retry should occur
     * @param nextTier the tier for the next retry
     * @param processingDurationMs how long processing took
     * @return new RetryMetadata with incremented retry count
     */
    public RetryMetadata forNextRetry(
            Throwable error,
            ErrorClassification errorType,
            Instant nextRetryTime,
            int nextTier,
            long processingDurationMs) {

        Instant now = Instant.now();
        
        RetryAttempt attempt = RetryAttempt.fromException(
                retryCount + 1,
                currentTier,
                errorType,
                error,
                processingDurationMs
        );

        List<RetryAttempt> newHistory = new ArrayList<>(retryHistory);
        // Keep only last 10 attempts to avoid header bloat
        if (newHistory.size() >= 10) {
            newHistory.remove(0);
        }
        newHistory.add(attempt);

        return builder()
                .correlationId(correlationId)
                .traceId(traceId)
                .spanId(spanId)
                .idempotencyKey(idempotencyKey)
                .originalTopic(originalTopic)
                .originalPartition(originalPartition)
                .originalOffset(originalOffset)
                .originalTimestamp(originalTimestamp)
                .originalKey(originalKey)
                .retryCount(retryCount + 1)
                .currentTier(nextTier)
                .firstFailureTime(firstFailureTime != null ? firstFailureTime : now)
                .lastFailureTime(now)
                .nextRetryTime(nextRetryTime)
                .retryHistory(newHistory)
                .lastErrorType(errorType)
                .lastErrorMessage(error != null ? error.getMessage() : "Unknown error")
                .lastExceptionClass(error != null ? error.getClass().getName() : "Unknown")
                .replayId(replayId)
                .replayTimestamp(replayTimestamp)
                .replayReason(replayReason)
                .build();
    }

    /**
     * Creates metadata for a message being replayed from DLT.
     *
     * @param replayId unique ID for this replay
     * @param reason the reason for replay
     * @param resetRetryCount whether to reset retry count to 0
     * @return new RetryMetadata for replay
     */
    public RetryMetadata forReplay(String replayId, String reason, boolean resetRetryCount) {
        return builder()
                .correlationId(correlationId)
                .traceId(traceId)
                .spanId(spanId)
                .idempotencyKey(idempotencyKey)
                .originalTopic(originalTopic)
                .originalPartition(originalPartition)
                .originalOffset(originalOffset)
                .originalTimestamp(originalTimestamp)
                .originalKey(originalKey)
                .retryCount(resetRetryCount ? 0 : retryCount)
                .currentTier(0)
                .firstFailureTime(firstFailureTime)
                .lastFailureTime(lastFailureTime)
                .nextRetryTime(null)
                .retryHistory(retryHistory)
                .lastErrorType(lastErrorType)
                .lastErrorMessage(lastErrorMessage)
                .lastExceptionClass(lastExceptionClass)
                .replayId(replayId)
                .replayTimestamp(Instant.now())
                .replayReason(reason)
                .build();
    }

    // ========== Getters ==========

    public String getCorrelationId() {
        return correlationId;
    }

    public Optional<String> getTraceId() {
        return Optional.ofNullable(traceId);
    }

    public Optional<String> getSpanId() {
        return Optional.ofNullable(spanId);
    }

    public Optional<String> getIdempotencyKey() {
        return Optional.ofNullable(idempotencyKey);
    }

    public String getOriginalTopic() {
        return originalTopic;
    }

    public int getOriginalPartition() {
        return originalPartition;
    }

    public long getOriginalOffset() {
        return originalOffset;
    }

    public Optional<Instant> getOriginalTimestamp() {
        return Optional.ofNullable(originalTimestamp);
    }

    public Optional<byte[]> getOriginalKey() {
        return Optional.ofNullable(originalKey != null ? originalKey.clone() : null);
    }

    public int getRetryCount() {
        return retryCount;
    }

    public int getCurrentTier() {
        return currentTier;
    }

    public Optional<Instant> getFirstFailureTime() {
        return Optional.ofNullable(firstFailureTime);
    }

    public Optional<Instant> getLastFailureTime() {
        return Optional.ofNullable(lastFailureTime);
    }

    public Optional<Instant> getNextRetryTime() {
        return Optional.ofNullable(nextRetryTime);
    }

    public List<RetryAttempt> getRetryHistory() {
        return retryHistory;
    }

    public Optional<ErrorClassification> getLastErrorType() {
        return Optional.ofNullable(lastErrorType);
    }

    public Optional<String> getLastErrorMessage() {
        return Optional.ofNullable(lastErrorMessage);
    }

    public Optional<String> getLastExceptionClass() {
        return Optional.ofNullable(lastExceptionClass);
    }

    public Optional<String> getReplayId() {
        return Optional.ofNullable(replayId);
    }

    public Optional<Instant> getReplayTimestamp() {
        return Optional.ofNullable(replayTimestamp);
    }

    public Optional<String> getReplayReason() {
        return Optional.ofNullable(replayReason);
    }

    // ========== Utility Methods ==========

    /**
     * @return true if this is the first processing attempt
     */
    public boolean isFirstAttempt() {
        return retryCount == 0;
    }

    /**
     * @return true if this message was replayed from DLT
     */
    public boolean isReplay() {
        return replayId != null;
    }

    /**
     * @return total duration from first failure to now
     */
    public Optional<Duration> getTotalRetryDuration() {
        if (firstFailureTime == null) {
            return Optional.empty();
        }
        return Optional.of(Duration.between(firstFailureTime, Instant.now()));
    }

    /**
     * @return duration from first failure to last failure
     */
    public Optional<Duration> getRetrySpan() {
        if (firstFailureTime == null || lastFailureTime == null) {
            return Optional.empty();
        }
        return Optional.of(Duration.between(firstFailureTime, lastFailureTime));
    }

    /**
     * @return message age since original timestamp
     */
    public Optional<Duration> getMessageAge() {
        if (originalTimestamp == null) {
            return Optional.empty();
        }
        return Optional.of(Duration.between(originalTimestamp, Instant.now()));
    }

    /**
     * Creates a builder for constructing RetryMetadata instances.
     */
    public static Builder builder() {
        return new Builder();
    }

    /**
     * Creates a builder pre-populated with this instance's values.
     */
    public Builder toBuilder() {
        return new Builder()
                .correlationId(correlationId)
                .traceId(traceId)
                .spanId(spanId)
                .idempotencyKey(idempotencyKey)
                .originalTopic(originalTopic)
                .originalPartition(originalPartition)
                .originalOffset(originalOffset)
                .originalTimestamp(originalTimestamp)
                .originalKey(originalKey)
                .retryCount(retryCount)
                .currentTier(currentTier)
                .firstFailureTime(firstFailureTime)
                .lastFailureTime(lastFailureTime)
                .nextRetryTime(nextRetryTime)
                .retryHistory(retryHistory)
                .lastErrorType(lastErrorType)
                .lastErrorMessage(lastErrorMessage)
                .lastExceptionClass(lastExceptionClass)
                .replayId(replayId)
                .replayTimestamp(replayTimestamp)
                .replayReason(replayReason);
    }

    @Override
    public String toString() {
        return String.format(
                "RetryMetadata[correlationId=%s, retryCount=%d, tier=%d, originalTopic=%s, lastError=%s]",
                correlationId, retryCount, currentTier, originalTopic, lastErrorType
        );
    }

    @Override
    public boolean equals(Object o) {
        if (this == o) return true;
        if (o == null || getClass() != o.getClass()) return false;
        RetryMetadata that = (RetryMetadata) o;
        return Objects.equals(correlationId, that.correlationId);
    }

    @Override
    public int hashCode() {
        return Objects.hash(correlationId);
    }

    /**
     * Builder for RetryMetadata.
     */
    public static final class Builder {
        private String correlationId;
        private String traceId;
        private String spanId;
        private String idempotencyKey;
        private String originalTopic;
        private int originalPartition;
        private long originalOffset;
        private Instant originalTimestamp;
        private byte[] originalKey;
        private int retryCount;
        private int currentTier;
        private Instant firstFailureTime;
        private Instant lastFailureTime;
        private Instant nextRetryTime;
        private List<RetryAttempt> retryHistory;
        private ErrorClassification lastErrorType;
        private String lastErrorMessage;
        private String lastExceptionClass;
        private String replayId;
        private Instant replayTimestamp;
        private String replayReason;

        private Builder() {}

        public Builder correlationId(String correlationId) {
            this.correlationId = correlationId;
            return this;
        }

        public Builder traceId(String traceId) {
            this.traceId = traceId;
            return this;
        }

        public Builder spanId(String spanId) {
            this.spanId = spanId;
            return this;
        }

        public Builder idempotencyKey(String idempotencyKey) {
            this.idempotencyKey = idempotencyKey;
            return this;
        }

        public Builder originalTopic(String originalTopic) {
            this.originalTopic = originalTopic;
            return this;
        }

        public Builder originalPartition(int originalPartition) {
            this.originalPartition = originalPartition;
            return this;
        }

        public Builder originalOffset(long originalOffset) {
            this.originalOffset = originalOffset;
            return this;
        }

        public Builder originalTimestamp(Instant originalTimestamp) {
            this.originalTimestamp = originalTimestamp;
            return this;
        }

        public Builder originalKey(byte[] originalKey) {
            this.originalKey = originalKey != null ? originalKey.clone() : null;
            return this;
        }

        public Builder retryCount(int retryCount) {
            this.retryCount = retryCount;
            return this;
        }

        public Builder currentTier(int currentTier) {
            this.currentTier = currentTier;
            return this;
        }

        public Builder firstFailureTime(Instant firstFailureTime) {
            this.firstFailureTime = firstFailureTime;
            return this;
        }

        public Builder lastFailureTime(Instant lastFailureTime) {
            this.lastFailureTime = lastFailureTime;
            return this;
        }

        public Builder nextRetryTime(Instant nextRetryTime) {
            this.nextRetryTime = nextRetryTime;
            return this;
        }

        public Builder retryHistory(List<RetryAttempt> retryHistory) {
            this.retryHistory = retryHistory;
            return this;
        }

        public Builder lastErrorType(ErrorClassification lastErrorType) {
            this.lastErrorType = lastErrorType;
            return this;
        }

        public Builder lastErrorMessage(String lastErrorMessage) {
            this.lastErrorMessage = lastErrorMessage;
            return this;
        }

        public Builder lastExceptionClass(String lastExceptionClass) {
            this.lastExceptionClass = lastExceptionClass;
            return this;
        }

        public Builder replayId(String replayId) {
            this.replayId = replayId;
            return this;
        }

        public Builder replayTimestamp(Instant replayTimestamp) {
            this.replayTimestamp = replayTimestamp;
            return this;
        }

        public Builder replayReason(String replayReason) {
            this.replayReason = replayReason;
            return this;
        }

        public RetryMetadata build() {
            if (correlationId == null) {
                correlationId = UUID.randomUUID().toString();
            }
            return new RetryMetadata(this);
        }
    }
}
