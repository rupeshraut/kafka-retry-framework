package com.example.kafka.retry.listener;

import com.example.kafka.retry.core.RetryMetadata;
import com.example.kafka.retry.header.HeaderCodec;
import com.example.kafka.retry.header.RetryHeaders;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.common.header.Header;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.context.ApplicationEventPublisher;
import org.springframework.kafka.listener.AcknowledgingMessageListener;
import org.springframework.kafka.support.Acknowledgment;

import java.nio.charset.StandardCharsets;
import java.time.Instant;
import java.util.Optional;

/**
 * Message listener for Dead Letter Topic (DLT).
 * <p>
 * This listener:
 * <ul>
 *     <li>Logs the failed message with full context</li>
 *     <li>Publishes a DltMessageArrivedEvent for external handling</li>
 *     <li>Can be extended to persist messages to a database</li>
 * </ul>
 *
 * @param <K> the key type
 * @param <V> the value type
 */
public class DltMessageListener<K, V> implements AcknowledgingMessageListener<K, V> {

    private static final Logger log = LoggerFactory.getLogger(DltMessageListener.class);

    private final HeaderCodec headerCodec;
    private final ApplicationEventPublisher eventPublisher;
    private final DltMessageHandler<K, V> messageHandler;
    private final String mainTopic;

    public DltMessageListener(
            HeaderCodec headerCodec,
            ApplicationEventPublisher eventPublisher,
            String mainTopic) {
        this(headerCodec, eventPublisher, null, mainTopic);
    }

    public DltMessageListener(
            HeaderCodec headerCodec,
            ApplicationEventPublisher eventPublisher,
            DltMessageHandler<K, V> messageHandler,
            String mainTopic) {
        this.headerCodec = headerCodec;
        this.eventPublisher = eventPublisher;
        this.messageHandler = messageHandler;
        this.mainTopic = mainTopic;
    }

    @Override
    public void onMessage(ConsumerRecord<K, V> record, Acknowledgment acknowledgment) {
        try {
            // Extract retry metadata
            RetryMetadata metadata = headerCodec.decode(record.headers())
                    .orElse(null);

            // Extract DLT-specific headers
            String dltReason = getHeaderValue(record, RetryHeaders.DLT_REASON);
            String dltTimestamp = getHeaderValue(record, RetryHeaders.DLT_TIMESTAMP);
            String totalAttempts = getHeaderValue(record, RetryHeaders.TOTAL_ATTEMPTS);
            String lastErrorType = getHeaderValue(record, RetryHeaders.LAST_ERROR_TYPE);
            String lastErrorMessage = getHeaderValue(record, RetryHeaders.LAST_ERROR_MESSAGE);
            String lastExceptionClass = getHeaderValue(record, RetryHeaders.LAST_EXCEPTION_CLASS);

            // Log the DLT arrival
            log.error("Message arrived in DLT: topic={} partition={} offset={} " +
                      "correlation={} reason={} totalAttempts={} lastError=[{}] {}",
                    record.topic(),
                    record.partition(),
                    record.offset(),
                    metadata != null ? metadata.getCorrelationId() : "unknown",
                    dltReason,
                    totalAttempts,
                    lastErrorType,
                    lastErrorMessage);

            // Create DLT message context
            DltMessageContext<K, V> context = new DltMessageContext<>(
                    record,
                    metadata,
                    mainTopic,
                    dltReason,
                    dltTimestamp != null ? Instant.parse(dltTimestamp) : Instant.now(),
                    totalAttempts != null ? Integer.parseInt(totalAttempts) : 0,
                    lastErrorType,
                    lastErrorMessage,
                    lastExceptionClass
            );

            // Call custom handler if provided
            if (messageHandler != null) {
                try {
                    messageHandler.handleDltMessage(context);
                } catch (Exception e) {
                    log.error("Error in DLT message handler: correlation={}",
                            context.getCorrelationId(), e);
                    // Continue processing - don't fail the DLT consumer
                }
            }

            // Publish event for external systems
            if (eventPublisher != null) {
                try {
                    eventPublisher.publishEvent(new DltMessageArrivedEvent(this, context));
                } catch (Exception e) {
                    log.warn("Failed to publish DLT event: correlation={}",
                            context.getCorrelationId(), e);
                }
            }

            acknowledgment.acknowledge();

        } catch (Exception e) {
            log.error("Error processing DLT message: topic={} partition={} offset={}",
                    record.topic(), record.partition(), record.offset(), e);
            // Acknowledge anyway to avoid infinite loop in DLT
            // The error has been logged for investigation
            acknowledgment.acknowledge();
        }
    }

    private String getHeaderValue(ConsumerRecord<K, V> record, String headerName) {
        Header header = record.headers().lastHeader(headerName);
        if (header == null || header.value() == null) {
            return null;
        }
        return new String(header.value(), StandardCharsets.UTF_8);
    }

    /**
     * Context object containing all information about a DLT message.
     */
    public static class DltMessageContext<K, V> {
        private final ConsumerRecord<K, V> record;
        private final RetryMetadata metadata;
        private final String mainTopic;
        private final String dltReason;
        private final Instant dltTimestamp;
        private final int totalAttempts;
        private final String lastErrorType;
        private final String lastErrorMessage;
        private final String lastExceptionClass;

        public DltMessageContext(
                ConsumerRecord<K, V> record,
                RetryMetadata metadata,
                String mainTopic,
                String dltReason,
                Instant dltTimestamp,
                int totalAttempts,
                String lastErrorType,
                String lastErrorMessage,
                String lastExceptionClass) {
            this.record = record;
            this.metadata = metadata;
            this.mainTopic = mainTopic;
            this.dltReason = dltReason;
            this.dltTimestamp = dltTimestamp;
            this.totalAttempts = totalAttempts;
            this.lastErrorType = lastErrorType;
            this.lastErrorMessage = lastErrorMessage;
            this.lastExceptionClass = lastExceptionClass;
        }

        public ConsumerRecord<K, V> getRecord() { return record; }
        public Optional<RetryMetadata> getMetadata() { return Optional.ofNullable(metadata); }
        public String getMainTopic() { return mainTopic; }
        public String getDltReason() { return dltReason; }
        public Instant getDltTimestamp() { return dltTimestamp; }
        public int getTotalAttempts() { return totalAttempts; }
        public String getLastErrorType() { return lastErrorType; }
        public String getLastErrorMessage() { return lastErrorMessage; }
        public String getLastExceptionClass() { return lastExceptionClass; }

        public String getCorrelationId() {
            return metadata != null ? metadata.getCorrelationId() : "unknown";
        }

        public K getKey() { return record.key(); }
        public V getValue() { return record.value(); }
        public String getTopic() { return record.topic(); }
        public int getPartition() { return record.partition(); }
        public long getOffset() { return record.offset(); }
    }

    /**
     * Interface for custom DLT message handling.
     */
    @FunctionalInterface
    public interface DltMessageHandler<K, V> {
        /**
         * Handles a message that has landed in the DLT.
         *
         * @param context the DLT message context
         */
        void handleDltMessage(DltMessageContext<K, V> context);
    }

    /**
     * Event published when a message arrives in the DLT.
     */
    public static class DltMessageArrivedEvent extends org.springframework.context.ApplicationEvent {
        private final DltMessageContext<?, ?> context;

        public DltMessageArrivedEvent(Object source, DltMessageContext<?, ?> context) {
            super(source);
            this.context = context;
        }

        public DltMessageContext<?, ?> getContext() {
            return context;
        }

        public String getCorrelationId() {
            return context.getCorrelationId();
        }

        public String getMainTopic() {
            return context.getMainTopic();
        }

        public String getDltReason() {
            return context.getDltReason();
        }
    }
}
