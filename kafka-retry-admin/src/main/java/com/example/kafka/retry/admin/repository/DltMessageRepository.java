package com.example.kafka.retry.admin.repository;

import com.example.kafka.retry.admin.model.DltMessage;

import java.time.Instant;
import java.util.List;
import java.util.Optional;

/**
 * Repository interface for DLT message persistence.
 * <p>
 * Implement this interface with your preferred data store (MongoDB, PostgreSQL, etc.).
 */
public interface DltMessageRepository {

    /**
     * Saves a DLT message.
     *
     * @param message the message to save
     * @return the saved message with ID populated
     */
    DltMessage save(DltMessage message);

    /**
     * Finds a message by ID.
     *
     * @param id the message ID
     * @return the message if found
     */
    Optional<DltMessage> findById(String id);

    /**
     * Finds a message by correlation ID.
     *
     * @param correlationId the correlation ID
     * @return the message if found
     */
    Optional<DltMessage> findByCorrelationId(String correlationId);

    /**
     * Finds messages by topic and status.
     *
     * @param topic the main topic name
     * @param status the status filter
     * @param limit maximum number of results
     * @return list of matching messages
     */
    List<DltMessage> findByTopicAndStatus(String topic, DltMessage.DltMessageStatus status, int limit);

    /**
     * Finds messages by topic within a time range.
     *
     * @param topic the main topic name
     * @param from start time (inclusive)
     * @param to end time (exclusive)
     * @param limit maximum number of results
     * @return list of matching messages
     */
    List<DltMessage> findByTopicAndTimeRange(String topic, Instant from, Instant to, int limit);

    /**
     * Finds all pending messages for a topic.
     *
     * @param topic the main topic name
     * @return list of pending messages
     */
    default List<DltMessage> findPendingByTopic(String topic) {
        return findByTopicAndStatus(topic, DltMessage.DltMessageStatus.PENDING, 1000);
    }

    /**
     * Counts messages by topic and status.
     *
     * @param topic the main topic name
     * @param status the status filter
     * @return count of matching messages
     */
    long countByTopicAndStatus(String topic, DltMessage.DltMessageStatus status);

    /**
     * Gets statistics for a topic.
     *
     * @param topic the main topic name
     * @return statistics
     */
    DltTopicStats getStatsByTopic(String topic);

    /**
     * Deletes a message by ID.
     *
     * @param id the message ID
     */
    void deleteById(String id);

    /**
     * Statistics for a DLT topic.
     */
    record DltTopicStats(
            String topic,
            long pending,
            long replayed,
            long discarded,
            long investigating,
            java.util.Map<String, Long> byErrorType
    ) {
        public long total() {
            return pending + replayed + discarded + investigating;
        }
    }
}
