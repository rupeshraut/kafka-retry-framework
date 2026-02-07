package com.example.kafka.retry.admin.repository;

import com.example.kafka.retry.admin.model.DltMessage;

import java.time.Instant;
import java.util.*;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.atomic.AtomicLong;
import java.util.stream.Collectors;

/**
 * In-memory implementation of {@link DltMessageRepository}.
 * <p>
 * Useful for testing and development. For production, use a persistent implementation.
 */
public class InMemoryDltMessageRepository implements DltMessageRepository {

    private final Map<String, DltMessage> storage = new ConcurrentHashMap<>();
    private final AtomicLong idGenerator = new AtomicLong();

    @Override
    public DltMessage save(DltMessage message) {
        if (message.getId() == null) {
            message.setId(String.valueOf(idGenerator.incrementAndGet()));
        }
        message.setUpdatedAt(Instant.now());
        storage.put(message.getId(), message);
        return message;
    }

    @Override
    public Optional<DltMessage> findById(String id) {
        return Optional.ofNullable(storage.get(id));
    }

    @Override
    public Optional<DltMessage> findByCorrelationId(String correlationId) {
        return storage.values().stream()
                .filter(m -> correlationId.equals(m.getCorrelationId()))
                .findFirst();
    }

    @Override
    public List<DltMessage> findByTopicAndStatus(String topic, DltMessage.DltMessageStatus status, int limit) {
        return storage.values().stream()
                .filter(m -> topic.equals(m.getTopic()))
                .filter(m -> status.equals(m.getStatus()))
                .sorted(Comparator.comparing(DltMessage::getDltArrivalTime).reversed())
                .limit(limit)
                .collect(Collectors.toList());
    }

    @Override
    public List<DltMessage> findByTopicAndTimeRange(String topic, Instant from, Instant to, int limit) {
        return storage.values().stream()
                .filter(m -> topic.equals(m.getTopic()))
                .filter(m -> {
                    Instant arrival = m.getDltArrivalTime();
                    return arrival != null && 
                           !arrival.isBefore(from) && 
                           arrival.isBefore(to);
                })
                .sorted(Comparator.comparing(DltMessage::getDltArrivalTime).reversed())
                .limit(limit)
                .collect(Collectors.toList());
    }

    @Override
    public long countByTopicAndStatus(String topic, DltMessage.DltMessageStatus status) {
        return storage.values().stream()
                .filter(m -> topic.equals(m.getTopic()))
                .filter(m -> status.equals(m.getStatus()))
                .count();
    }

    @Override
    public DltTopicStats getStatsByTopic(String topic) {
        List<DltMessage> messages = storage.values().stream()
                .filter(m -> topic.equals(m.getTopic()))
                .toList();

        long pending = messages.stream()
                .filter(m -> m.getStatus() == DltMessage.DltMessageStatus.PENDING)
                .count();
        long replayed = messages.stream()
                .filter(m -> m.getStatus() == DltMessage.DltMessageStatus.REPLAYED)
                .count();
        long discarded = messages.stream()
                .filter(m -> m.getStatus() == DltMessage.DltMessageStatus.DISCARDED)
                .count();
        long investigating = messages.stream()
                .filter(m -> m.getStatus() == DltMessage.DltMessageStatus.INVESTIGATING)
                .count();

        Map<String, Long> byErrorType = messages.stream()
                .filter(m -> m.getFinalErrorType() != null)
                .collect(Collectors.groupingBy(
                        DltMessage::getFinalErrorType,
                        Collectors.counting()
                ));

        return new DltTopicStats(topic, pending, replayed, discarded, investigating, byErrorType);
    }

    @Override
    public void deleteById(String id) {
        storage.remove(id);
    }

    /**
     * Clears all messages. Useful for testing.
     */
    public void clear() {
        storage.clear();
    }

    /**
     * Gets the total count of messages.
     */
    public int size() {
        return storage.size();
    }
}
