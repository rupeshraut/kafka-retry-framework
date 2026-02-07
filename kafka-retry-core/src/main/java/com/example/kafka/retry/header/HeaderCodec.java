package com.example.kafka.retry.header;

import com.example.kafka.retry.core.ErrorClassification;
import com.example.kafka.retry.core.RetryAttempt;
import com.example.kafka.retry.core.RetryMetadata;
import com.fasterxml.jackson.core.JsonProcessingException;
import com.fasterxml.jackson.core.type.TypeReference;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.datatype.jsr310.JavaTimeModule;
import org.apache.kafka.common.header.Header;
import org.apache.kafka.common.header.Headers;
import org.apache.kafka.common.header.internals.RecordHeader;
import org.apache.kafka.common.header.internals.RecordHeaders;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.nio.charset.StandardCharsets;
import java.time.Instant;
import java.util.ArrayList;
import java.util.Collections;
import java.util.List;
import java.util.Optional;

/**
 * Codec for serializing and deserializing {@link RetryMetadata} to/from Kafka headers.
 * <p>
 * Thread-safe and stateless - can be used as a singleton.
 */
public class HeaderCodec {

    private static final Logger log = LoggerFactory.getLogger(HeaderCodec.class);
    
    private final ObjectMapper objectMapper;

    public HeaderCodec() {
        this.objectMapper = new ObjectMapper();
        this.objectMapper.registerModule(new JavaTimeModule());
    }

    public HeaderCodec(ObjectMapper objectMapper) {
        this.objectMapper = objectMapper;
    }

    /**
     * Encodes RetryMetadata into Kafka headers.
     *
     * @param metadata the metadata to encode
     * @return Headers containing the encoded metadata
     */
    public Headers encode(RetryMetadata metadata) {
        RecordHeaders headers = new RecordHeaders();

        // Identity & Tracing
        addHeader(headers, RetryHeaders.CORRELATION_ID, metadata.getCorrelationId());
        metadata.getTraceId().ifPresent(v -> addHeader(headers, RetryHeaders.TRACE_ID, v));
        metadata.getSpanId().ifPresent(v -> addHeader(headers, RetryHeaders.SPAN_ID, v));
        metadata.getIdempotencyKey().ifPresent(v -> addHeader(headers, RetryHeaders.IDEMPOTENCY_KEY, v));

        // Original Message Location
        addHeader(headers, RetryHeaders.ORIGINAL_TOPIC, metadata.getOriginalTopic());
        addHeader(headers, RetryHeaders.ORIGINAL_PARTITION, String.valueOf(metadata.getOriginalPartition()));
        addHeader(headers, RetryHeaders.ORIGINAL_OFFSET, String.valueOf(metadata.getOriginalOffset()));
        metadata.getOriginalTimestamp().ifPresent(v -> 
                addHeader(headers, RetryHeaders.ORIGINAL_TIMESTAMP, v.toString()));

        // Retry State
        addHeader(headers, RetryHeaders.RETRY_COUNT, String.valueOf(metadata.getRetryCount()));
        addHeader(headers, RetryHeaders.CURRENT_TIER, String.valueOf(metadata.getCurrentTier()));
        metadata.getFirstFailureTime().ifPresent(v -> 
                addHeader(headers, RetryHeaders.FIRST_FAILURE_TIME, v.toString()));
        metadata.getLastFailureTime().ifPresent(v -> 
                addHeader(headers, RetryHeaders.LAST_FAILURE_TIME, v.toString()));
        metadata.getNextRetryTime().ifPresent(v -> 
                addHeader(headers, RetryHeaders.NEXT_RETRY_TIME, v.toString()));

        // Retry History (JSON encoded, compact)
        if (!metadata.getRetryHistory().isEmpty()) {
            try {
                String historyJson = objectMapper.writeValueAsString(
                        encodeRetryHistory(metadata.getRetryHistory())
                );
                addHeader(headers, RetryHeaders.RETRY_HISTORY, historyJson);
            } catch (JsonProcessingException e) {
                log.warn("Failed to encode retry history: {}", e.getMessage());
            }
        }

        // Error Information
        metadata.getLastErrorType().ifPresent(v -> 
                addHeader(headers, RetryHeaders.LAST_ERROR_TYPE, v.name()));
        metadata.getLastErrorMessage().ifPresent(v -> 
                addHeader(headers, RetryHeaders.LAST_ERROR_MESSAGE, truncate(v, 500)));
        metadata.getLastExceptionClass().ifPresent(v -> 
                addHeader(headers, RetryHeaders.LAST_EXCEPTION_CLASS, v));

        // Replay Information
        metadata.getReplayId().ifPresent(v -> addHeader(headers, RetryHeaders.REPLAY_ID, v));
        metadata.getReplayTimestamp().ifPresent(v -> 
                addHeader(headers, RetryHeaders.REPLAY_TIMESTAMP, v.toString()));
        metadata.getReplayReason().ifPresent(v -> addHeader(headers, RetryHeaders.REPLAY_REASON, v));

        return headers;
    }

    /**
     * Decodes RetryMetadata from Kafka headers.
     *
     * @param headers the headers to decode
     * @return decoded RetryMetadata, or empty if no retry headers present
     */
    public Optional<RetryMetadata> decode(Headers headers) {
        if (headers == null) {
            return Optional.empty();
        }

        String correlationId = getHeaderValue(headers, RetryHeaders.CORRELATION_ID);
        if (correlationId == null) {
            // No retry metadata present
            return Optional.empty();
        }

        RetryMetadata.Builder builder = RetryMetadata.builder()
                .correlationId(correlationId);

        // Identity & Tracing
        Optional.ofNullable(getHeaderValue(headers, RetryHeaders.TRACE_ID))
                .ifPresent(builder::traceId);
        Optional.ofNullable(getHeaderValue(headers, RetryHeaders.SPAN_ID))
                .ifPresent(builder::spanId);
        Optional.ofNullable(getHeaderValue(headers, RetryHeaders.IDEMPOTENCY_KEY))
                .ifPresent(builder::idempotencyKey);

        // Original Message Location
        Optional.ofNullable(getHeaderValue(headers, RetryHeaders.ORIGINAL_TOPIC))
                .ifPresent(builder::originalTopic);
        Optional.ofNullable(getHeaderValue(headers, RetryHeaders.ORIGINAL_PARTITION))
                .map(Integer::parseInt)
                .ifPresent(builder::originalPartition);
        Optional.ofNullable(getHeaderValue(headers, RetryHeaders.ORIGINAL_OFFSET))
                .map(Long::parseLong)
                .ifPresent(builder::originalOffset);
        Optional.ofNullable(getHeaderValue(headers, RetryHeaders.ORIGINAL_TIMESTAMP))
                .map(Instant::parse)
                .ifPresent(builder::originalTimestamp);

        // Retry State
        Optional.ofNullable(getHeaderValue(headers, RetryHeaders.RETRY_COUNT))
                .map(Integer::parseInt)
                .ifPresent(builder::retryCount);
        Optional.ofNullable(getHeaderValue(headers, RetryHeaders.CURRENT_TIER))
                .map(Integer::parseInt)
                .ifPresent(builder::currentTier);
        Optional.ofNullable(getHeaderValue(headers, RetryHeaders.FIRST_FAILURE_TIME))
                .map(Instant::parse)
                .ifPresent(builder::firstFailureTime);
        Optional.ofNullable(getHeaderValue(headers, RetryHeaders.LAST_FAILURE_TIME))
                .map(Instant::parse)
                .ifPresent(builder::lastFailureTime);
        Optional.ofNullable(getHeaderValue(headers, RetryHeaders.NEXT_RETRY_TIME))
                .map(Instant::parse)
                .ifPresent(builder::nextRetryTime);

        // Retry History
        String historyJson = getHeaderValue(headers, RetryHeaders.RETRY_HISTORY);
        if (historyJson != null) {
            try {
                List<CompactRetryAttempt> compactHistory = objectMapper.readValue(
                        historyJson, 
                        new TypeReference<List<CompactRetryAttempt>>() {}
                );
                builder.retryHistory(decodeRetryHistory(compactHistory));
            } catch (JsonProcessingException e) {
                log.warn("Failed to decode retry history: {}", e.getMessage());
            }
        }

        // Error Information
        Optional.ofNullable(getHeaderValue(headers, RetryHeaders.LAST_ERROR_TYPE))
                .map(ErrorClassification::valueOf)
                .ifPresent(builder::lastErrorType);
        Optional.ofNullable(getHeaderValue(headers, RetryHeaders.LAST_ERROR_MESSAGE))
                .ifPresent(builder::lastErrorMessage);
        Optional.ofNullable(getHeaderValue(headers, RetryHeaders.LAST_EXCEPTION_CLASS))
                .ifPresent(builder::lastExceptionClass);

        // Replay Information
        Optional.ofNullable(getHeaderValue(headers, RetryHeaders.REPLAY_ID))
                .ifPresent(builder::replayId);
        Optional.ofNullable(getHeaderValue(headers, RetryHeaders.REPLAY_TIMESTAMP))
                .map(Instant::parse)
                .ifPresent(builder::replayTimestamp);
        Optional.ofNullable(getHeaderValue(headers, RetryHeaders.REPLAY_REASON))
                .ifPresent(builder::replayReason);

        return Optional.of(builder.build());
    }

    /**
     * Merges retry headers into existing headers, preserving non-retry headers.
     *
     * @param existing existing headers
     * @param metadata new retry metadata
     * @return merged headers
     */
    public Headers mergeHeaders(Headers existing, RetryMetadata metadata) {
        Headers retryHeaders = encode(metadata);
        RecordHeaders merged = new RecordHeaders();

        // Copy non-retry headers from existing
        for (Header header : existing) {
            if (!RetryHeaders.isRetryHeader(header.key())) {
                merged.add(header);
            }
        }

        // Add retry headers
        for (Header header : retryHeaders) {
            merged.add(header);
        }

        return merged;
    }

    /**
     * Copies all headers from source to a new RecordHeaders.
     */
    public Headers copyHeaders(Headers source) {
        RecordHeaders copy = new RecordHeaders();
        for (Header header : source) {
            copy.add(header);
        }
        return copy;
    }

    private void addHeader(RecordHeaders headers, String key, String value) {
        if (value != null) {
            headers.add(new RecordHeader(key, value.getBytes(StandardCharsets.UTF_8)));
        }
    }

    private String getHeaderValue(Headers headers, String key) {
        Header header = headers.lastHeader(key);
        if (header == null || header.value() == null) {
            return null;
        }
        return new String(header.value(), StandardCharsets.UTF_8);
    }

    private String truncate(String value, int maxLength) {
        if (value == null || value.length() <= maxLength) {
            return value;
        }
        return value.substring(0, maxLength - 3) + "...";
    }

    /**
     * Encodes retry history to compact format for header storage.
     */
    private List<CompactRetryAttempt> encodeRetryHistory(List<RetryAttempt> history) {
        return history.stream()
                .map(a -> new CompactRetryAttempt(
                        a.attemptNumber(),
                        a.tier(),
                        a.timestamp().toEpochMilli(),
                        a.errorType().name(),
                        a.processingDurationMs()
                ))
                .toList();
    }

    /**
     * Decodes retry history from compact format.
     */
    private List<RetryAttempt> decodeRetryHistory(List<CompactRetryAttempt> compact) {
        if (compact == null) {
            return Collections.emptyList();
        }
        List<RetryAttempt> history = new ArrayList<>();
        for (CompactRetryAttempt c : compact) {
            history.add(new RetryAttempt(
                    c.n,
                    c.t,
                    Instant.ofEpochMilli(c.ts),
                    ErrorClassification.valueOf(c.e),
                    null, // Message not stored in compact format
                    null, // Exception class not stored in compact format
                    c.d
            ));
        }
        return history;
    }

    /**
     * Compact representation for retry history to minimize header size.
     * Uses short field names to reduce JSON size.
     */
    private record CompactRetryAttempt(
            int n,   // attemptNumber
            int t,   // tier
            long ts, // timestamp (epoch millis)
            String e, // errorType
            long d   // processingDurationMs
    ) {}
}
