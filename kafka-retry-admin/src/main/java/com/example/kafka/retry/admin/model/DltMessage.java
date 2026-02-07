package com.example.kafka.retry.admin.model;

import java.time.Instant;
import java.util.HashMap;
import java.util.Map;

/**
 * Entity representing a message in the Dead Letter Topic.
 * <p>
 * This is a portable model that can be used with different persistence backends
 * (MongoDB, JPA, etc.) by creating appropriate repository implementations.
 */
public class DltMessage {

    private String id;
    private String topic;
    private int partition;
    private long offset;
    private String key;
    private String payload;
    private Map<String, String> headers = new HashMap<>();

    // Retry metadata
    private String correlationId;
    private int retryCount;
    private Instant firstFailureTime;
    private Instant dltArrivalTime;
    private long totalRetryDurationMs;

    // Error details
    private String finalErrorType;
    private String finalErrorMessage;
    private String finalExceptionClass;
    private String dltReason;

    // Admin state
    private DltMessageStatus status = DltMessageStatus.PENDING;
    private Instant replayedAt;
    private String replayedBy;
    private String replayTargetTopic;
    private String discardReason;
    private String notes;

    // Audit
    private Instant createdAt;
    private Instant updatedAt;

    public DltMessage() {
        this.createdAt = Instant.now();
        this.updatedAt = Instant.now();
    }

    // Getters and Setters
    public String getId() { return id; }
    public void setId(String id) { this.id = id; }

    public String getTopic() { return topic; }
    public void setTopic(String topic) { this.topic = topic; }

    public int getPartition() { return partition; }
    public void setPartition(int partition) { this.partition = partition; }

    public long getOffset() { return offset; }
    public void setOffset(long offset) { this.offset = offset; }

    public String getKey() { return key; }
    public void setKey(String key) { this.key = key; }

    public String getPayload() { return payload; }
    public void setPayload(String payload) { this.payload = payload; }

    public Map<String, String> getHeaders() { return headers; }
    public void setHeaders(Map<String, String> headers) { this.headers = headers; }

    public String getCorrelationId() { return correlationId; }
    public void setCorrelationId(String correlationId) { this.correlationId = correlationId; }

    public int getRetryCount() { return retryCount; }
    public void setRetryCount(int retryCount) { this.retryCount = retryCount; }

    public Instant getFirstFailureTime() { return firstFailureTime; }
    public void setFirstFailureTime(Instant firstFailureTime) { this.firstFailureTime = firstFailureTime; }

    public Instant getDltArrivalTime() { return dltArrivalTime; }
    public void setDltArrivalTime(Instant dltArrivalTime) { this.dltArrivalTime = dltArrivalTime; }

    public long getTotalRetryDurationMs() { return totalRetryDurationMs; }
    public void setTotalRetryDurationMs(long totalRetryDurationMs) { 
        this.totalRetryDurationMs = totalRetryDurationMs; 
    }

    public String getFinalErrorType() { return finalErrorType; }
    public void setFinalErrorType(String finalErrorType) { this.finalErrorType = finalErrorType; }

    public String getFinalErrorMessage() { return finalErrorMessage; }
    public void setFinalErrorMessage(String finalErrorMessage) { this.finalErrorMessage = finalErrorMessage; }

    public String getFinalExceptionClass() { return finalExceptionClass; }
    public void setFinalExceptionClass(String finalExceptionClass) { 
        this.finalExceptionClass = finalExceptionClass; 
    }

    public String getDltReason() { return dltReason; }
    public void setDltReason(String dltReason) { this.dltReason = dltReason; }

    public DltMessageStatus getStatus() { return status; }
    public void setStatus(DltMessageStatus status) { 
        this.status = status; 
        this.updatedAt = Instant.now();
    }

    public Instant getReplayedAt() { return replayedAt; }
    public void setReplayedAt(Instant replayedAt) { this.replayedAt = replayedAt; }

    public String getReplayedBy() { return replayedBy; }
    public void setReplayedBy(String replayedBy) { this.replayedBy = replayedBy; }

    public String getReplayTargetTopic() { return replayTargetTopic; }
    public void setReplayTargetTopic(String replayTargetTopic) { this.replayTargetTopic = replayTargetTopic; }

    public String getDiscardReason() { return discardReason; }
    public void setDiscardReason(String discardReason) { this.discardReason = discardReason; }

    public String getNotes() { return notes; }
    public void setNotes(String notes) { this.notes = notes; }

    public Instant getCreatedAt() { return createdAt; }
    public void setCreatedAt(Instant createdAt) { this.createdAt = createdAt; }

    public Instant getUpdatedAt() { return updatedAt; }
    public void setUpdatedAt(Instant updatedAt) { this.updatedAt = updatedAt; }

    /**
     * Status of a DLT message.
     */
    public enum DltMessageStatus {
        /** Awaiting action */
        PENDING,
        /** Replayed to main or retry topic */
        REPLAYED,
        /** Manually discarded */
        DISCARDED,
        /** Under investigation */
        INVESTIGATING
    }

    @Override
    public String toString() {
        return String.format("DltMessage[id=%s, correlationId=%s, status=%s, topic=%s]",
                id, correlationId, status, topic);
    }
}
